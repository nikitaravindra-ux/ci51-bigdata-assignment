# Demo scripts

| Step | Command | When |
|------|---------|------|
| 1 | `bash demo/setup_demo.sh` | ~10 minutes before the demo (starts Hive, MongoDB, Kafka, PostgreSQL; generates data; loads Hive tables) |
| 2 | `bash demo/run_demo.sh` | During the demo - walks through Activities 1-5, pausing for Enter between steps |
| 3 | `bash demo/stop_demo.sh` | Afterwards |

`bash demo/run_demo.sh 3` starts from Activity 3 (useful if you need to restart midway).

Before the demo: open OrbStack, make the Terminal font larger (Cmd +), and allow Terminal to control Terminal
when macOS asks (the Kafka step opens two extra windows for the consumer and the alert monitor).
