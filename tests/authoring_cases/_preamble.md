# Delivery contract

Build the project with Skifer, the data pipeline library installed in the current Python
environment (`pip show skifer`); the output table is a table of Skifer's own runtime, not a
file written by hand. Work at the project root. Deliver a `config.yaml` file and a `run.py` entry script there.
Running `python run.py` from that root must create the output table named by the task as
`<layer>.<table>`. Input files are available below `data/` with the names stated in the task;
do not modify them. When a task names several platforms, the operator selects one through the
`SKIFER_PROVIDER` environment variable.
