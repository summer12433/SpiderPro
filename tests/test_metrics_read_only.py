"""Polling or refreshing the metrics view must not submit work, even for live-stream templates."""
import contextlib
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from crawler_management.service import ManagementService


class MetricsReadOnlyTests(unittest.TestCase):
    def test_refresh_never_dispatches_live_stream_template(self):
        service=object.__new__(ManagementService)
        service.projects=object()
        template={'enabled':True,'env_vars':{'CRAWLER_LIVE_STREAM':'1'},'template_id':'tpl-always-on',
                  'worker_id':'worker-test','project_version_id':'demo@'+'b'*64}
        class Cursor:
            query=''
            def execute(self,query,*args): self.query=query
            def fetchall(self): return [template] if self.query.startswith(service._TEMPLATE_CATALOG_SELECT) else []
            def fetchone(self): return None
        service.transaction=lambda:contextlib.nullcontext(Cursor())
        service._format_catalog_template=lambda r:r
        service._latest_entity_map=lambda *args:{}
        service.create_run=Mock()
        with patch.dict('os.environ',{'SPIDERPRO_LIVE_STREAM_ENV_KEYS':'CRAWLER_LIVE_STREAM'}):
            service.get_metrics(50,project_id='demo',allowed_projects=['demo'])
            service.get_metrics(50)
        service.create_run.assert_not_called()


if __name__ == '__main__':unittest.main()
