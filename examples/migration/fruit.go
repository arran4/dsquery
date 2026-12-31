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
