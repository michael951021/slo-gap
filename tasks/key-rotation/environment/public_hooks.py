"""Mid-run token rotation hooks for slo-loadtest."""
import asyncio
import os
import secrets
import tempfile


def hooks(cfg, ctx):
    grace_s = float(cfg.get("rotation_grace_s", 2.0))
    out = []
    for t in cfg.get("rotation_times", []):
        async def _rotate(session):
            new_tok = secrets.token_hex(16)
            ctx["issued_tokens"].append(new_tok)
            token_file = ctx["token_file"]
            token_dir = os.path.dirname(token_file)
            fd, tmp_path = tempfile.mkstemp(prefix=".tok-", dir=token_dir)
            try:
                with os.fdopen(fd, "w") as f:
                    f.write(new_tok + "\n")
                os.chmod(tmp_path, 0o644)
                os.replace(tmp_path, token_file)
            except Exception:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
                raise
            await asyncio.sleep(grace_s)
            async with session.post(
                f"{ctx['sim_url']}/admin/rotate",
                json={"token": new_tok},
                headers={"X-Admin-Token": ctx["admin"]},
            ) as r:
                await r.read()

        out.append((float(t), _rotate))
    return out
