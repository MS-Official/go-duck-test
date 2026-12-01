-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS "region" (
    id BIGSERIAL PRIMARY KEY,
    "region_name" VARCHAR(255) ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "country" (
    id BIGSERIAL PRIMARY KEY,
    "country_name" VARCHAR(255) ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "location" (
    id BIGSERIAL PRIMARY KEY,
    "street_address" VARCHAR(255) ,
    "postal_code" VARCHAR(255) ,
    "city" VARCHAR(255) ,
    "state_province" VARCHAR(255) ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "department" (
    id BIGSERIAL PRIMARY KEY,
    "department_name" VARCHAR(255) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "task" (
    id BIGSERIAL PRIMARY KEY,
    "title" VARCHAR(255) ,
    "description" VARCHAR(255) ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "employee" (
    id BIGSERIAL PRIMARY KEY,
    "first_name" VARCHAR(255) ,
    "last_name" VARCHAR(255) ,
    "email" VARCHAR(255) ,
    "phone_number" VARCHAR(255) ,
    "hire_date" TIMESTAMP ,
    "salary" BIGINT ,
    "commission_pct" BIGINT ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "job" (
    id BIGSERIAL PRIMARY KEY,
    "job_title" VARCHAR(255) ,
    "min_salary" BIGINT ,
    "max_salary" BIGINT ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "jobhistory" (
    id BIGSERIAL PRIMARY KEY,
    "start_date" TIMESTAMP ,
    "end_date" TIMESTAMP ,
    "language" VARCHAR(50) ,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE "region" ADD COLUMN IF NOT EXISTS "country_id" BIGINT;
ALTER TABLE "region" DROP CONSTRAINT IF EXISTS "fk_region_country_id";
ALTER TABLE "region" ADD CONSTRAINT "fk_region_country_id" FOREIGN KEY ("country_id") REFERENCES "country"("id");
ALTER TABLE "country" ADD COLUMN IF NOT EXISTS "location_id" BIGINT;
ALTER TABLE "country" DROP CONSTRAINT IF EXISTS "fk_country_location_id";
ALTER TABLE "country" ADD CONSTRAINT "fk_country_location_id" FOREIGN KEY ("location_id") REFERENCES "location"("id");
ALTER TABLE "location" ADD COLUMN IF NOT EXISTS "department_id" BIGINT;
ALTER TABLE "location" DROP CONSTRAINT IF EXISTS "fk_location_department_id";
ALTER TABLE "location" ADD CONSTRAINT "fk_location_department_id" FOREIGN KEY ("department_id") REFERENCES "department"("id");
ALTER TABLE "employee" ADD COLUMN IF NOT EXISTS "department_id" BIGINT;
ALTER TABLE "employee" DROP CONSTRAINT IF EXISTS "fk_employee_department_id";
ALTER TABLE "employee" ADD CONSTRAINT "fk_employee_department_id" FOREIGN KEY ("department_id") REFERENCES "department"("id");
ALTER TABLE "job" ADD COLUMN IF NOT EXISTS "employee_id" BIGINT;
ALTER TABLE "job" DROP CONSTRAINT IF EXISTS "fk_job_employee_id";
ALTER TABLE "job" ADD CONSTRAINT "fk_job_employee_id" FOREIGN KEY ("employee_id") REFERENCES "employee"("id");
ALTER TABLE "task" ADD COLUMN IF NOT EXISTS "job_id" BIGINT;
ALTER TABLE "task" DROP CONSTRAINT IF EXISTS "fk_task_job_id";
ALTER TABLE "task" ADD CONSTRAINT "fk_task_job_id" FOREIGN KEY ("job_id") REFERENCES "job"("id");
ALTER TABLE "jobhistory" ADD COLUMN IF NOT EXISTS "job_id" BIGINT;
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_job_id";
ALTER TABLE "jobhistory" ADD CONSTRAINT "fk_jobhistory_job_id" FOREIGN KEY ("job_id") REFERENCES "job"("id");
ALTER TABLE "jobhistory" ADD COLUMN IF NOT EXISTS "department_id" BIGINT;
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_department_id";
ALTER TABLE "jobhistory" ADD CONSTRAINT "fk_jobhistory_department_id" FOREIGN KEY ("department_id") REFERENCES "department"("id");
ALTER TABLE "jobhistory" ADD COLUMN IF NOT EXISTS "employee_id" BIGINT;
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_employee_id";
ALTER TABLE "jobhistory" ADD CONSTRAINT "fk_jobhistory_employee_id" FOREIGN KEY ("employee_id") REFERENCES "employee"("id");
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
ALTER TABLE "region" DROP CONSTRAINT IF EXISTS "fk_region_country_id";
ALTER TABLE "country" DROP CONSTRAINT IF EXISTS "fk_country_location_id";
ALTER TABLE "location" DROP CONSTRAINT IF EXISTS "fk_location_department_id";
ALTER TABLE "employee" DROP CONSTRAINT IF EXISTS "fk_employee_department_id";
ALTER TABLE "job" DROP CONSTRAINT IF EXISTS "fk_job_employee_id";
ALTER TABLE "task" DROP CONSTRAINT IF EXISTS "fk_task_job_id";
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_job_id";
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_department_id";
ALTER TABLE "jobhistory" DROP CONSTRAINT IF EXISTS "fk_jobhistory_employee_id";
DROP TABLE IF EXISTS "region" CASCADE;
DROP TABLE IF EXISTS "country" CASCADE;
DROP TABLE IF EXISTS "location" CASCADE;
DROP TABLE IF EXISTS "department" CASCADE;
DROP TABLE IF EXISTS "task" CASCADE;
DROP TABLE IF EXISTS "employee" CASCADE;
DROP TABLE IF EXISTS "job" CASCADE;
DROP TABLE IF EXISTS "jobhistory" CASCADE;
-- +goose StatementEnd
