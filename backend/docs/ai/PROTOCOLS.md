# Additional Network Protocols

## GraphQL Surface
- **Endpoint**: `POST /graphql` (Secured via JWT and Tenant headers)
- **Playground**: GraphQL Playground UI is enabled on the server.
- **Queries**: `list[Entity]s(page: Int, size: Int)`, `get[Entity](id: ID!)`
- **Mutations**: `create[Entity](input: CreateInput)`, `update[Entity](id: ID!, input: UpdateInput)`, `delete[Entity](id: ID!)`
- **Postman Collection Integration**: The auto-generated Postman collection includes a comprehensive **GraphQL Federation Layer** folder containing test queries and mutations for all entities.

## WebSocket Engine
- **Endpoint**: `ws[s]://host/ws?token={JWT}`
- **Format**: JSON Envelope Payload with HMAC-SHA256 digital signature: `{ "type": "...", "payload": {...} }`

## gRPC & gRPC-Web Engine
- **Native Kratos gRPC Port**: `9000` (TCP)
- **gRPC-Web Proxy Port**: `9090` (HTTP/1.1 for web clients)
- **Proto Definitions**: Located in `api/v1/*.proto`
