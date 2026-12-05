# Call a Laravel PHP activity from Laravel Go

Send an HTTP request to a Laravel Go app to start `orders.checkout`. The
workflow calls `billing.render_invoice_pdf` on the Laravel PHP worker and returns
the invoice path. The example activity returns an illustrative path.

Use Go 1.27 or newer, PHP 8.3 or newer with `ext-pcntl`, Composer, `jq`, and the
Durable Workflow CLI. These steps use the CLI's loopback development Server and
the default namespace and queue. Use a local shell with the Durable Workflow
credential variables unset.

From the root of this repository, set `example` to the source directory and
create separate PHP and Go apps.

```sh
example="$PWD/integrations/laravel/examples/php-activity"
workspace=$(mktemp -d)
cd "$workspace"
composer create-project 'laravel/laravel:^12.0' billing
cd billing
composer require 'durable-workflow/sdk:3.47.0'
php artisan vendor:publish --tag=durable-workflow-config
mkdir -p app/Activities
cp "$example/InvoiceActivities.php" app/Activities/

cd "$workspace"
mkdir shop
cd shop
cp "$example/main.go" .
go mod init example.com/shop
go get go.durable-workflow.com/sdk/integrations/laravel@v0.4.0
go mod tidy
go build -o shop .
```

Start the Server in one terminal.

```sh
dw server:start-dev
```

From `billing`, start the PHP worker. The SDK discovers the activity in
`app/Activities`.

```sh
APP_ENV=local php artisan durable-workflow:work
```

From `shop`, start the Go worker and then the loopback HTTP server in separate
terminals.

```sh
APP_ENV=local ./shop durable-workflow:work
```

```sh
APP_ENV=local ./shop serve --host=127.0.0.1 --port=8094
```

Wait for both workers to print `Registered and polling`. Start the checkout
and request the result using the workflow and run IDs returned by that request.

```sh
orders=http://127.0.0.1:8094/api/orders
started=$(curl -fsS -X POST "$orders/A104/checkout")
workflow_id=$(printf '%s' "$started" | jq -er .workflow_id)
run_id=$(printf '%s' "$started" | jq -er .run_id)
curl -fsS "$orders/checkout/$workflow_id/$run_id"
```

The result is `{"path":"invoices/A104.pdf"}`. The Go worker registers only the
workflow. The PHP worker registers the matching activity by its stable name.
