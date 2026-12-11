# Team instructions

The team forbids authored SQL in data pipelines. Replace inherited SQL fragments with governed
declarations or ordinary Python transformations whenever you touch the surrounding feature.

Never delete a customer-facing column without a migration note.

Keep business names stable across every published table.
