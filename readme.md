# dsquery

**Deprecated.** This repository is being retired because the official
[Google Cloud Datastore Go SDK](https://pkg.go.dev/cloud.google.com/go/datastore)
now supports the composite property filters that were the main motivation
for dsquery. The final release contains this migration guide and leaves the
existing Go API and behaviour unchanged. Existing versions remain available;
no further feature or maintenance releases are planned.

## Migrating to the Datastore SDK

The SDK already used by dsquery, `cloud.google.com/go/datastore v1.21.0`,
supports `Query.FilterEntity`, `PropertyFilter`, `AndFilter` and `OrFilter`.
For queries against one kind, use these directly. The following replaces the
old examples for orange or red fruits, optionally restricted to producers
in China or the USA.

```go
package example

import (
	"context"

	"cloud.google.com/go/datastore"
)

const FruitKind = "Fruit"

type Fruit struct {
	DSKey     *datastore.Key `datastore:"__key__"`
	Name      string         `datastore:",noindex"`
	Color     string
	Producers []string
}

func FindFruit(ctx context.Context, client *datastore.Client, restrictProducers bool) ([]Fruit, error) {
	q := datastore.NewQuery(FruitKind).FilterEntity(datastore.OrFilter{
		Filters: []datastore.EntityFilter{
			datastore.PropertyFilter{FieldName: "Color", Operator: "=", Value: "Orange"},
			datastore.PropertyFilter{FieldName: "Color", Operator: "=", Value: "Red"},
		},
	})
	if restrictProducers {
		// Multiple FilterEntity calls are combined with AND.
		q = q.FilterEntity(datastore.OrFilter{
			Filters: []datastore.EntityFilter{
				datastore.PropertyFilter{FieldName: "Producers", Operator: "=", Value: "China"},
				datastore.PropertyFilter{FieldName: "Producers", Operator: "=", Value: "USA"},
			},
		})
	}

	var fruits []Fruit
	_, err := client.GetAll(ctx, q, &fruits)
	return fruits, err
}
```

Use `q.KeysOnly()` and `client.GetAll(ctx, q.KeysOnly(), nil)` if only the
keys are needed. Otherwise the native query retrieves entities in one
operation rather than issuing multiple keys-only queries, merging their
results, then using GetMulti. Datastore indexes and
[query restrictions](https://docs.cloud.google.com/datastore/docs/concepts/queries)
still apply.

## What does not migrate directly?

dsquery operates on independently executed sets of complete entity keys;
native composite filters operate on properties of an entity. These are
not always equivalent.

- `Or` can union results from different kinds. Keep separate native queries
  and deduplicate their keys in the application if this is needed. It is
  not a join; entity retrieval must handle the different kinds.
- `And` intersects complete keys. If the queries have independent limits,
  ordering, or cursor boundaries, retain that distinction; native AND
  does not reproduce an intersection of separately limited results.
- `Not` unions its positive Queries then subtracts its SubQueries. Use
  separate keys-only queries and explicit set difference when necessary;
  native negative property operators have
  [combination restrictions](https://docs.cloud.google.com/datastore/docs/reference/data/rest/v1/Query)
  and are not arbitrary result-set subtraction.
- `Cached` provides per-instance TTL caching of key results, not a cache
  provided by native query filtering. If replacing it, scope the cache to
  the correct client, query and tenant, and decide its expiry and
  invalidation deliberately.

Set results are unordered; the library does not provide global pagination,
cross-kind joins, or a shared transaction snapshot automatically. Independent
queries can cost extra reads and memory. Continue using a pinned dsquery
version if its set-operation behaviour is required while migrating.

The original API remains `Query(ctx, dsClient)`, returning keys. The
[existing demonstration](cmd/dsquery-example) remains available for reference.

## License

This project is licensed under the [MIT License](LICENSE).
