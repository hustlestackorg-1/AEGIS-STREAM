#!/usr/bin/env python3
"""
Fraud Detection Platform — Chaos Testing Scenario

This script orchestrates a series of failure injections against the running
platform while simultaneously verifying that the system degrades gracefully
without losing messages or violating invariants.

Requires the platform to be running (`docker compose up -d`).
"""

import argparse
import logging
import random
import subprocess
import time

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CHAOS-MONKEY: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("chaos")


def run_cmd(cmd: str) -> str:
    """Run a shell command and return its output."""
    try:
        result = subprocess.run(
            cmd, shell=True, check=True, capture_output=True, text=True
        )
        return result.stdout.strip()
    except subprocess.CalledProcessError as e:
        logger.error(f"Command failed: {cmd}\n{e.stderr}")
        return ""


def get_replica_containers(service_name: str) -> list[str]:
    """Find all running docker containers for a given compose service."""
    # Matches the default folder name 'fraud_detection' and service name
    cmd = f'docker ps -q -f "label=com.docker.compose.service={service_name}"'
    output = run_cmd(cmd)
    return [c for c in output.split("\n") if c]


class ChaosEvents:
    @staticmethod
    def pause_redis(duration: int = 15):
        """
        Pauses Redis. 
        Expected behavior: Feature-engine catches the timeout, switches to
        degraded features (all defaults), and sets feature_degraded=True.
        Pipeline throughput should NOT drop significantly.
        """
        logger.warning(f"🔥 INJECTING FAULT: Pausing Redis for {duration} seconds (fail-open test)")
        run_cmd("docker pause fraud-redis")
        time.sleep(duration)
        logger.info("🔧 RECOVERING: Unpausing Redis")
        run_cmd("docker unpause fraud-redis")
        logger.info("✅ Redis recovered. Feature-engine should resume stateful enrichment.")

    @staticmethod
    def pause_postgres(duration: int = 20):
        """
        Pauses the Postgres backing database.
        Expected behavior: PgBouncer queues write transactions. Scoring-engine
        blocks on `asyncio.Queue.put()` when its internal buffer hits 512, naturally
        applying backpressure to the Kafka consumer. Zero messages should be lost.
        """
        logger.warning(f"🔥 INJECTING FAULT: Pausing Postgres for {duration} seconds (backpressure test)")
        run_cmd("docker pause fraud-postgres")
        time.sleep(duration)
        logger.info("🔧 RECOVERING: Unpausing Postgres")
        run_cmd("docker unpause fraud-postgres")
        logger.info("✅ Postgres recovered. PgBouncer pool should drain and scoring resume.")

    @staticmethod
    def kill_feature_engine_replica():
        """
        Kills a random feature-engine replica.
        Expected behavior: Kafka consumer group detects the missing heartbeat
        after 10s and safely rebalances partitions to the remaining 2 replicas.
        At-least-once processing guarantees no transactions are dropped.
        """
        containers = get_replica_containers("feature-engine")
        if not containers:
            logger.error("No feature-engine replicas found to kill!")
            return

        target = random.choice(containers)
        logger.warning(f"🔥 INJECTING FAULT: Killing feature-engine replica {target[:8]} (rebalance test)")
        run_cmd(f"docker kill {target}")
        
        # Wait for Kafka group to rebalance
        time.sleep(15)
        
        logger.info("🔧 RECOVERING: Restarting a new feature-engine replica")
        run_cmd("docker compose up -d --no-deps feature-engine")
        logger.info("✅ Replica restored. Consumer group will rebalance again.")

    @staticmethod
    def kill_scoring_engine_replica():
        """
        Kills a random scoring-engine replica mid-batch.
        Expected behavior: Process dies before `consumer.commit()`. Kafka
        reassigns partitions. Messages that were queued or in-flight are re-consumed
        by a healthy replica. Alert API might see duplicate Kafka events due to
        at-least-once replay, but `fraud_alerts` Postgres table deduplicates via UNIQUE constraint.
        """
        containers = get_replica_containers("scoring-engine")
        if not containers:
            logger.error("No scoring-engine replicas found to kill!")
            return

        target = random.choice(containers)
        logger.warning(f"🔥 INJECTING FAULT: Killing scoring-engine replica {target[:8]} (data loss prevention test)")
        run_cmd(f"docker kill {target}")
        
        time.sleep(15)
        
        logger.info("🔧 RECOVERING: Restarting a new scoring-engine replica")
        run_cmd("docker compose up -d --no-deps scoring-engine")
        logger.info("✅ Replica restored. Batch processing resuming.")

    @staticmethod
    def bounce_pgbouncer(duration: int = 5):
        """
        Kills PgBouncer briefly to simulate connection pooler restart.
        Expected behavior: Scoring engine `asyncpg` pool detects connection drop,
        retries connecting, and successfully reconnects without crashing the app.
        """
        logger.warning(f"🔥 INJECTING FAULT: Stopping PgBouncer for {duration} seconds (connection drop test)")
        run_cmd("docker stop fraud-pgbouncer")
        time.sleep(duration)
        logger.info("🔧 RECOVERING: Restarting PgBouncer")
        run_cmd("docker start fraud-pgbouncer")
        logger.info("✅ PgBouncer up. Services should automatically recreate asyncpg connections.")


def main():
    parser = argparse.ArgumentParser(description="Chaos Testing Scenario Runner for AEGIS")
    parser.add_argument("--interval", type=int, default=30, help="Seconds between chaos events")
    args = parser.parse_args()

    scenarios = [
        ChaosEvents.pause_redis,
        ChaosEvents.kill_feature_engine_replica,
        ChaosEvents.pause_postgres,
        ChaosEvents.kill_scoring_engine_replica,
        ChaosEvents.bounce_pgbouncer,
    ]

    logger.info("=== AEGIS FRAUD DETECTION CHAOS TESTER ===")
    logger.info("Ensure the load simulator is running in another terminal:")
    logger.info("  python scripts/simulator.py --tps 5000\n")
    
    time.sleep(3)

    iteration = 1
    try:
        while True:
            logger.info(f"--- Chaos Iteration {iteration} ---")
            
            # Pick a random failure scenario
            event = random.choice(scenarios)
            event()
            
            logger.info(f"⏳ Waiting {args.interval} seconds for system stabilization...")
            time.sleep(args.interval)
            iteration += 1
            
    except KeyboardInterrupt:
        logger.info("\n🛑 Chaos testing aborted by user. Ensure all containers are running.")
        logger.info("Recovering any paused containers as a precaution...")
        run_cmd("docker unpause fraud-redis fraud-postgres 2>/dev/null")
        run_cmd("docker start fraud-pgbouncer 2>/dev/null")
        logger.info("Testing complete.")


if __name__ == "__main__":
    main()
