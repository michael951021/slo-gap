"""Fault-injection hook: SIGKILL the service process group mid-run and restart it."""
import asyncio


def hooks(cfg, ctx):
    pcfg = cfg["pipeline"]
    kill_at = pcfg["kill_at_s"]
    restart_delay = pcfg.get("restart_delay_s", 1.0)

    async def kill_and_restart(_session):
        ctx["kill_svc"]()
        await asyncio.sleep(restart_delay)
        ctx["launch_svc"]()

    return [(kill_at, kill_and_restart)]
