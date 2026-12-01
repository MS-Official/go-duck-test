# Native CRUD Interceptors (Hooks)

To avoid modifying generated controllers, GO-DUCK generates an `interceptors/` package. Each entity has its own interceptor file (e.g. `account_interceptor.go`) pre-tagged with `// @go-duck-preserve`. Developers can write custom `BeforeCreate`, `AfterCreate`, etc. hooks here to silently mutate payloads, validate data, or completely abort the operation by returning an error!

### Payload Mutation
Because Go passes structs by pointer (`*models.Entity`) and maps by reference (`map[string]interface{}`), any modifications you make to the payload inside the interceptor are automatically applied to the controller's instance before it hits the database. You do not need to return the modified data.

### Validation & Aborting
If a `Before` hook returns a non-nil `error`, the controller will immediately abort the transaction and return a `400 Bad Request` to the client with the error message.
