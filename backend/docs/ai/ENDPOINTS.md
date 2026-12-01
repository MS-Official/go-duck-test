# REST & gRPC API Surface

## Base Path: `/test-go-duck/api`

### Standard Entity Endpoints

#### Region
- `GET /test-go-duck/api/regions` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/regions/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/regions/:id`
- `POST /test-go-duck/api/regions`
- `PUT /test-go-duck/api/regions/:id`
- `DELETE /test-go-duck/api/regions/:id`
- `POST /test-go-duck/api/regions/bulk` (Bulk Create/Update)

#### Country
- `GET /test-go-duck/api/countrys` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/countrys/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/countrys/:id`
- `POST /test-go-duck/api/countrys`
- `PUT /test-go-duck/api/countrys/:id`
- `DELETE /test-go-duck/api/countrys/:id`
- `POST /test-go-duck/api/countrys/bulk` (Bulk Create/Update)

#### Location
- `GET /test-go-duck/api/locations` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/locations/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/locations/:id`
- `POST /test-go-duck/api/locations`
- `PUT /test-go-duck/api/locations/:id`
- `DELETE /test-go-duck/api/locations/:id`
- `POST /test-go-duck/api/locations/bulk` (Bulk Create/Update)

#### Department
- `GET /test-go-duck/api/departments` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/departments/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/departments/:id`
- `POST /test-go-duck/api/departments`
- `PUT /test-go-duck/api/departments/:id`
- `DELETE /test-go-duck/api/departments/:id`
- `POST /test-go-duck/api/departments/bulk` (Bulk Create/Update)

#### Task
- `GET /test-go-duck/api/tasks` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/tasks/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/tasks/:id`
- `POST /test-go-duck/api/tasks`
- `PUT /test-go-duck/api/tasks/:id`
- `DELETE /test-go-duck/api/tasks/:id`
- `POST /test-go-duck/api/tasks/bulk` (Bulk Create/Update)

#### Employee
- `GET /test-go-duck/api/employees` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/employees/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/employees/:id`
- `POST /test-go-duck/api/employees`
- `PUT /test-go-duck/api/employees/:id`
- `DELETE /test-go-duck/api/employees/:id`
- `POST /test-go-duck/api/employees/bulk` (Bulk Create/Update)

#### Job
- `GET /test-go-duck/api/jobs` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/jobs/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/jobs/:id`
- `POST /test-go-duck/api/jobs`
- `PUT /test-go-duck/api/jobs/:id`
- `DELETE /test-go-duck/api/jobs/:id`
- `POST /test-go-duck/api/jobs/bulk` (Bulk Create/Update)

#### JobHistory
- `GET /test-go-duck/api/jobhistorys` (Single-Entity Meta-Filtering, Pagination & Sorting, e.g. `?page=1&size=10&sort=id,asc`)
- `GET /test-go-duck/api/jobhistorys/eager` (Dynamic Join & Eager Loading for nested data)
- `GET /test-go-duck/api/jobhistorys/:id`
- `POST /test-go-duck/api/jobhistorys`
- `PUT /test-go-duck/api/jobhistorys/:id`
- `DELETE /test-go-duck/api/jobhistorys/:id`
- `POST /test-go-duck/api/jobhistorys/bulk` (Bulk Create/Update)

## Infrastructure & Management APIs (SuperAdmin Protected)
- `GET /test-go-duck/api/admin/audit` (Fetches Global Delta logs from the Centralized Audit Engine)
- `POST /test-go-duck/api/admin/metering/limit` (Set SaaS Quota limits)
- `POST /management/tenant/assign` (Dynamically initialize new Tenant DBs)
- `GET /management/tenant/provisions` (List all tenant database and role provisions)
- `GET|POST /management/access-policy` (List / create Access Policy authorization rules)
- `PUT|DELETE /management/access-policy/:id` (Replace / remove a rule)
- `PATCH /management/access-policy/:id/toggle` (Enable or disable a rule without editing it)
- `POST /management/access-policy/simulate` (Dry-run a request against the live rule set)

> Access Policy rules (`access_policies` table) are evaluated on EVERY request by `middleware/access_policy.go`.
> Precedence is by specificity, not declaration order: user pin > named realm role > exact path > named method,
> plus `priority * 100`, with DENY winning exact ties. An endpoint named by any active ALLOW rule becomes a
> whitelist; an endpoint no rule mentions is allowed, so an empty table changes nothing.

## Open APIs (No JWT required)
None specified.
