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
For queries against one kind, use these directly. The following is the native
SDK equivalent of the legacy examples below for orange or red fruits,
optionally restricted to producers in China or the USA.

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

## Legacy usage: using dsquery directly

For existing applications, dsquery is a Go query builder and executor for
Google Cloud Datastore. It wraps existing `*datastore.Query` values to combine
them using Boolean operations such as AND and OR. It runs keys-only queries;
retrieve entities afterwards with the Datastore client's `GetMulti`.

Install an existing released version with `go get github.com/arran4/dsquery@v1.0.11`
(or keep your application's pinned version). The runnable demonstration is in
[cmd/dsquery-example](cmd/dsquery-example); run
`go run ./cmd/dsquery-example -project YOUR_PROJECT_ID` from a checkout with
Datastore credentials and representative data available.

### Examples

Given this data in the `Fruit` kind:

| Key | Name | Color | Producers |
| --- | --- | --- | --- |
| `123` | `Potato` | `Brown` | `[Ireland, Peru, Scotland]` |
| `234` | `Orange` | `Orange` | `[USA, Brazil, China]` |
| `345` | `Chilli` | `Red` | `[Mexico, Turkey, China]` |

The first function finds all fruits that are orange or red using `dsquery.Or`.
The second finds all fruits that are (orange OR red) AND (grown in China OR USA)
using a `dsquery.And` with nested `dsquery.Or` subqueries. Both examples return
Orange and Chilli for the data above; their result order is unspecified.
Each accepts an authenticated `*datastore.Client`, returns errors to its caller,
and uses `Query(ctx, client)` followed by `GetMulti`. The complete example is
also compiled from [examples/legacy/fruit.go](examples/legacy/fruit.go).

```go
package legacy

import (
	"context"

	"cloud.google.com/go/datastore"
	"github.com/arran4/dsquery"
)

const FruitKind = "Fruit"

type Fruit struct {
	DSKey     *datastore.Key `datastore:"__key__"`
	Name      string         `datastore:",noindex"`
	Color     string
	Producers []string
}

func FindFruit(ctx context.Context, client *datastore.Client) ([]Fruit, error) {
	fruitQuery := &dsquery.Or{
		Name: "root fruit query",
		Queries: []*datastore.Query{
			datastore.NewQuery(FruitKind).FilterField("Color", "=", "Orange"),
			datastore.NewQuery(FruitKind).FilterField("Color", "=", "Red"),
		},
	}
	return getFruits(ctx, client, fruitQuery)
}

func FindFruitByProducer(ctx context.Context, client *datastore.Client) ([]Fruit, error) {
	fruitQuery := &dsquery.And{
		Name: "root fruit query",
		SubQueries: []dsquery.Query{
			&dsquery.Or{
				Name: "color query",
				Queries: []*datastore.Query{
					datastore.NewQuery(FruitKind).FilterField("Color", "=", "Orange"),
					datastore.NewQuery(FruitKind).FilterField("Color", "=", "Red"),
				},
			},
			&dsquery.Or{
				Name: "country query",
				Queries: []*datastore.Query{
					datastore.NewQuery(FruitKind).FilterField("Producers", "=", "USA"),
					datastore.NewQuery(FruitKind).FilterField("Producers", "=", "China"),
				},
			},
		},
	}
	return getFruits(ctx, client, fruitQuery)
}

func getFruits(ctx context.Context, client *datastore.Client, query dsquery.Query) ([]Fruit, error) {
	keys, err := query.Query(ctx, client)
	if err != nil {
		return nil, err
	}
	fruits := make([]Fruit, len(keys))
	if len(keys) == 0 {
		return fruits, nil
	}
	if err := client.GetMulti(ctx, keys, fruits); err != nil {
		return nil, err
	}
	return fruits, nil
}
```

## License

This project is licensed under the [MIT License](LICENSE).
