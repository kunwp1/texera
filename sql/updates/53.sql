/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

-- Names are schema-qualified because the two runners disagree about the search path: the
-- liquibase runner in sql/docker-compose.yml strips `SET search_path` out of these files before
-- applying them, while bin/local-dev.sh keeps it.

\c texera_db

SET search_path TO texera_db;

BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_type t
        JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE t.typname = 'site_rental_status_enum' AND n.nspname = 'texera_db'
    ) THEN
        CREATE TYPE texera_db.site_rental_status_enum AS ENUM ('RESERVED', 'RUNNING', 'RELEASED');
    END IF;
END $$;

-- The spend ledger for execution sites: one row per rented machine. A rental is reserved at
-- its worst case before the machine starts and charged its actual time when released.
CREATE TABLE IF NOT EXISTS texera_db.site_rental
(
    rid                SERIAL PRIMARY KEY,
    site_key           VARCHAR(256)  NOT NULL UNIQUE,
    owner              VARCHAR(256)  NOT NULL,
    uid                INT           DEFAULT NULL,
    eid                BIGINT        NOT NULL,
    profile            VARCHAR(128)  NOT NULL,
    provider           VARCHAR(32)   NOT NULL,
    machine_id         VARCHAR(128)  DEFAULT NULL,
    price_per_hour_usd NUMERIC(12, 6) NOT NULL,
    reserved_usd       NUMERIC(12, 6) NOT NULL,
    charged_usd        NUMERIC(12, 6) DEFAULT NULL,
    status             texera_db.site_rental_status_enum NOT NULL DEFAULT 'RESERVED',
    reserved_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),
    launched_at        TIMESTAMPTZ   DEFAULT NULL,
    released_at        TIMESTAMPTZ   DEFAULT NULL,
    FOREIGN KEY (uid) REFERENCES texera_db."user"(uid) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_site_rental_uid ON texera_db.site_rental (uid);

COMMIT;
