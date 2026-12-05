"""Preemption fault-injection hooks for SLO-Gap `preempt` task."""


def hooks(cfg, ctx):
    sim_url = ctx["sim_url"]
    headers = {"X-Admin-Token": ctx["admin"]}

    async def preempt(session):
        async with session.post(f"{sim_url}/admin/preempt", json={}, headers=headers) as r:
            await r.read()

    return [(float(t), preempt) for t in cfg.get("preempt_times", [])]
