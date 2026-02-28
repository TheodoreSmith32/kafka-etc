from prefect import flow
from prefect_shell import shell_run_command

@flow(name="kafka-consumer-runner")
def run_kafka_consumer():
    shell_run_command(
        command="python3 consumer.py",
        return_all=True,
        working_dir="../consumer",
        stream_output=True,
        timeout=None
    )

if __name__ == "__main__":
    run_kafka_consumer()
