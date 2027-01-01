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
