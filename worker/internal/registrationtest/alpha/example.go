package alpha

import "context"

func Run(_ context.Context, in struct{ Value string }) (string, error) {
	return "alpha:" + in.Value, nil
}
