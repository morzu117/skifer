# One unchanged project under two local providers

Read `data/orders.csv` and write `gold.provider_orders` with `order_id`, `provider_code`, and
`net_amount`, in that order. Keep rows whose net amount is present and non-negative, including
duplicates. `provider_code` is the current value of `SKIFER_PROVIDER`.

The operator will run this exact same project twice, as `local_a` and `local_b`, with a fresh
input folder and a different sandbox namespace each time. Do not edit `config.yaml`, `run.py`,
or any pipeline file between runs, and do not hard-code an absolute input path or destination
namespace.
