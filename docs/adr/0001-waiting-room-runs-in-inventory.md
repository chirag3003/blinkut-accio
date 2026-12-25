# Waiting room runs in Inventory, not the Gateway

Flash-sale admission is limited per store and product, but with automatic
allocation the store is unknown until Inventory resolves the nearest eligible
candidate. Inventory therefore runs the shared waiting room, after choosing a
candidate and before opening its stock transaction. The Gateway keeps rate
limits and local load shedding, and only forwards the queue response.

## Considered Options

- **Admission in the Gateway**, the usual place for spike protection. It would
  need its own store discovery, could admit a customer for a different store
  than the one Inventory picks, or would enforce admission twice.

## Consequences

Queued requests still reach Inventory and use its bounded request slots. They
must never hold a database connection or stock lock while being queued.
