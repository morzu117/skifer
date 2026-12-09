<!-- skifer:begin -->
Start with `skifer guide`. Express transformations in pipeline YAML first.
Use a Spark Column rule only when YAML cannot express the operation. If
portability is required, refuse the unsupported operation.
Run `skifer validate <pipeline.yaml>` and `skifer lint` before execution.
<!-- skifer:end -->
