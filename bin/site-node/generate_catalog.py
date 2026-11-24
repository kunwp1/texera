#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Regenerate common/config/src/main/resources/site-catalog.conf, the execution-site menu.

Prices are AWS's current Linux on-demand prices for the region, read from the public price
list the EC2 pricing page uses (no AWS credentials needed). GPU counts and models are not in
that list, so they come from GPU_SPECS below.

    python3 bin/site-node/generate_catalog.py [--region "US West (Oregon)"] [--max-hours 1]
"""

import argparse
import datetime
import gzip
import json
import pathlib
import re
import urllib.parse
import urllib.request

PRICE_URL = (
    "https://b0.p.awsstatic.com/pricing/2.0/meteredUnitMaps/ec2/USD/current/"
    "ec2-ondemand-without-sec-sel/{region}/Linux/index.json"
)

# Every Linux instance type the region offers is listed. The ones the site node cannot fully
# use still appear, so users and agents see the whole menu; their descriptions say why.

# NVIDIA GPU family -> (model, memory per GPU in GiB, {size: GPU count}); sizes not listed have
# one GPU. Families missing here are still offered, described from the price list alone.
GPU_SPECS = {
    "p2": ("NVIDIA K80", 12, {"8xlarge": 8, "16xlarge": 16}),
    "p3": ("NVIDIA V100", 16, {"8xlarge": 4, "16xlarge": 8}),
    "p3dn": ("NVIDIA V100", 32, {"24xlarge": 8}),
    "g3": ("NVIDIA M60", 8, {"8xlarge": 2, "16xlarge": 4}),
    "g3s": ("NVIDIA M60", 8, {}),
    "g5g": ("NVIDIA T4G", 16, {"16xlarge": 2, "metal": 2}),
    "g4dn": ("NVIDIA T4", 16, {"12xlarge": 4, "metal": 8}),
    "g5": ("NVIDIA A10G", 24, {"12xlarge": 4, "24xlarge": 4, "48xlarge": 8}),
    "g6": ("NVIDIA L4", 24, {"12xlarge": 4, "24xlarge": 4, "48xlarge": 8}),
    "g6e": ("NVIDIA L40S", 48, {"12xlarge": 4, "24xlarge": 4, "48xlarge": 8}),
    "p4d": ("NVIDIA A100", 40, {"24xlarge": 8}),
    "p4de": ("NVIDIA A100", 80, {"24xlarge": 8}),
    "p5": ("NVIDIA H100", 80, {"48xlarge": 8}),
    "p5e": ("NVIDIA H200", 141, {"48xlarge": 8}),
    "p5en": ("NVIDIA H200", 141, {"48xlarge": 8}),
    "p6-b200": ("NVIDIA B200", 179, {"48xlarge": 8}),
    "p6-b300": ("NVIDIA B300", 268, {"48xlarge": 8}),
}

# GPUs the site image's CUDA build of torch no longer supports (Kepler, Maxwell).
UNSUPPORTED_GPUS = {"p2", "g3", "g3s"}

# Accelerators other than NVIDIA GPUs. The site node runs on these machines as on any CPU
# machine; operators can reach the accelerator only with its own SDK, which the image lacks.
OTHER_ACCELERATORS = {
    "g4ad": "AMD Radeon Pro V520 GPU",
    "inf1": "AWS Inferentia",
    "inf2": "AWS Inferentia2",
    "trn1": "AWS Trainium",
    "trn1n": "AWS Trainium",
    "trn2": "AWS Trainium2",
    "dl1": "Habana Gaudi",
    "dl2q": "Qualcomm AI 100",
    "f1": "Xilinx FPGA",
    "f2": "AMD FPGA",
    "vt1": "Xilinx video transcoder",
}

OUT = pathlib.Path(__file__).resolve().parents[2] / "common/config/src/main/resources/site-catalog.conf"


def fetch(region: str) -> dict:
    url = PRICE_URL.format(region=urllib.parse.quote(region))
    with urllib.request.urlopen(url, timeout=60) as resp:
        raw = resp.read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    entries = json.loads(raw)["regions"][region].values()
    return {e["Instance Type"]: e for e in entries}


def architecture(family: str) -> str:
    """AWS names Graviton (Arm) families with a "g" after the generation: c7g, m8gd, g5g, is4gen."""
    match = re.match(r"^([a-z]+)(\d+)([a-z]*)$", family)
    return "arm64" if family == "a1" or (match and "g" in match.group(3)) else "x86_64"


def size_key(instance_type: str) -> tuple:
    size = instance_type.split(".", 1)[1]
    order = {"large": 1, "xlarge": 2, "metal": 10_000}
    if size in order:
        return (order[size],)
    match = re.match(r"(\d+)xlarge", size)
    return (2 * int(match.group(1)),) if match else (9_999,)


def profiles(prices: dict, max_hours: float) -> list:
    """One profile per instance type, with the structured fields requirement matching reads."""
    rows = []
    for instance_type, entry in prices.items():
        family, _, size = instance_type.partition(".")
        arch = architecture(family)
        vcpus = int(entry["vCPU"])
        memory = float(entry["Memory"].replace(" GiB", "").replace(",", ""))
        base = f"{vcpus} vCPU, {memory:g} GiB memory" + (", Arm (Graviton)" if arch == "arm64" else "")
        gpus, gpu_model, gpu_memory, accelerator = 0, "", 0, ""
        if family in GPU_SPECS:
            gpu_model, gpu_memory, counts = GPU_SPECS[family]
            gpus = counts.get(size, 1)
            description = f"{gpus}x {gpu_model} ({gpu_memory} GiB each), {base}"
            if family in UNSUPPORTED_GPUS:
                description += "; GPU too old for the site image, runs as CPU only"
                gpus, gpu_model, gpu_memory = 0, "", 0
        elif family in OTHER_ACCELERATORS:
            accelerator = OTHER_ACCELERATORS[family]
            description = f"{accelerator}, {base}; the site image cannot use the accelerator"
        elif entry["Instance Family"] == "GPU instance":
            gpus, gpu_model = 1, "NVIDIA (unlisted)"
            description = f"NVIDIA GPU (model and count: see AWS docs for {family}), {base}"
        else:
            description = f"{base}, no GPU ({entry['Instance Family'].lower()})"
        group = 1 if gpus else (2 if accelerator else 0)
        rows.append(
            (
                (group, family, size_key(instance_type)),
                {
                    "name": instance_type,
                    "provider": "ec2",
                    "instance-type": instance_type,
                    "description": description,
                    "price-per-hour-usd": round(float(entry["price"]), 6),
                    "max-hours": max_hours,
                    "gpu": gpus > 0,
                    "architecture": arch,
                    "vcpus": vcpus,
                    "memory-gib": memory,
                    "gpus": gpus,
                    "gpu-model": gpu_model,
                    "gpu-memory-gib": gpu_memory,
                    "accelerator": accelerator,
                },
            )
        )
    rows.sort(key=lambda r: r[0])
    return [row for _, row in rows]


def render(region: str, rows: list) -> str:
    header = open(__file__).read().split('"""', 1)[0].split("\nimport", 1)[0]
    license_lines = [line for line in header.splitlines() if line.startswith("#") and not line.startswith("#!")]
    body = [
        *license_lines,
        "",
        "# GENERATED by bin/site-node/generate_catalog.py -- do not edit by hand; rerun it instead.",
        f"# Linux on-demand prices for {region}, as published by AWS on {datetime.date.today()}.",
        "",
        "site.profiles = [",
    ]
    for row in rows:
        fields = ", ".join(f"{k} = {json.dumps(v)}" for k, v in row.items())
        body.append(f"    {{ {fields} }},")
    body.append(
        '    { name = "local-docker", provider = "docker", instance-type = "container", '
        'description = "A container on this machine, for testing", price-per-hour-usd = 0, '
        'max-hours = 1, gpu = false, architecture = "x86_64", vcpus = 0, memory-gib = 0, gpus = 0, '
        'gpu-model = "", gpu-memory-gib = 0, accelerator = "" }'
    )
    body.append("]")
    return "\n".join(body) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--region", default="US West (Oregon)")
    parser.add_argument("--max-hours", type=float, default=1.0)
    args = parser.parse_args()
    rows = profiles(fetch(args.region), args.max_hours)
    OUT.write_text(render(args.region, rows))
    print(f"wrote {len(rows)} EC2 profiles (+ local-docker) to {OUT}")


if __name__ == "__main__":
    main()
