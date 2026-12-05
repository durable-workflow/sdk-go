<?php

declare(strict_types=1);

namespace App\Activities;

use DurableWorkflow\Attribute\Activity;
use DurableWorkflow\Worker\ActivityContext;

final class InvoiceActivities
{
    #[Activity('billing.render_invoice_pdf')]
    public function render(ActivityContext $context, array $invoice): array
    {
        return ['path' => "invoices/{$invoice['order_id']}.pdf"];
    }
}
