from webfluid.core.ext import scheduler
from apscheduler.triggers.interval import IntervalTrigger
from wf_peering.jobs import guarded
from wf_peering.settings import settings
from datetime import datetime, timedelta, UTC

FIRST_REPLICATION = timedelta(seconds=20)


def setup(topology):
    now = datetime.now(UTC)
    first = min(FIRST_REPLICATION, timedelta(seconds=settings.integrity_interval))
    scheduler.add_job(replicate, IntervalTrigger(seconds=settings.integrity_interval),
                      next_run_time=now + first, misfire_grace_time=None, coalesce=True)
    if topology.role == "master":
        scheduler.add_job(operator, IntervalTrigger(hours=24), next_run_time=now + timedelta(seconds=20),
                          misfire_grace_time=None, coalesce=True)
        if not topology.primary:
            scheduler.add_job(contact, IntervalTrigger(hours=1), next_run_time=now + timedelta(seconds=40),
                              misfire_grace_time=None, coalesce=True)


@guarded("replicate")
async def replicate():
    from wf_peering.services import BindingService
    from fluid.utils.apps import AppRegistry
    if not await BindingService.network(): return
    await AppRegistry.ensure_rows()
    for app in await AppRegistry.active_apps(): await AppRegistry.replicate(app)


@guarded("operator")
async def operator():
    from fluid.utils.operator import OperatorService
    await OperatorService.maintain()


@guarded("contact")
async def contact():
    from fluid.services import ContactService
    await ContactService.refresh(force=True)
