from collections import namedtuple
import unittest
from unittest.mock import Mock, patch

from flask import Flask
from alerta.database.backends.postgres.base import Backend
from alerta.database.backends.postgres.receipt_detail import find_receipt


class ReceiptDetailTest(unittest.TestCase):
    target='79c063f0-a7c2-46a4-83ed-501a118da426'

    def test_one_scoped_record_or_legacy_ambiguity(self):
        row=namedtuple('SiteRecord','id')(self.target)
        for records,expected in [([],None),([row],row),([row,row],NotImplemented),
                                 ([row._replace(id=None)],NotImplemented),([{'id':self.target}],NotImplemented)]:
            with self.subTest(records=records):
                backend=Mock()
                backend._fetchall.return_value=records
                result=find_receipt(backend,self.target.upper(),['east'],'customer=ANY(%(customers)s)')
                self.assertIs(result,expected)
                sql,values=backend._fetchall.call_args.args
                self.assertEqual(values,{'normalized':self.target,'pattern':'^'+self.target.upper(),'customers':['east']})
                self.assertEqual(sql.count('customer=ANY(%(customers)s)'),4)
                self.assertEqual(sql.count('LIMIT 2'),4)

    def test_writer_and_site_loader_keep_original_query(self):
        app=Flask(__name__)
        app.config['FASTPATH_RECEIPT_ID_DETAIL']=True
        app.add_url_rule('/alert/<value>','api.get_alert',lambda value:value, methods=['GET','PUT'])
        backend=Backend()
        for path,verb in [(f'/alert/{self.target}','PUT'),(f'/alert/{self.target}?view=operator-ack','GET')]:
            with app.test_request_context(path,method=verb), patch.object(backend,'_fetchone',return_value=None) as legacy:
                self.assertIsNone(backend.get_alert(self.target,['east']))
                self.assertIn('last_receive_id ~*',legacy.call_args.args[0])
        with app.test_request_context('/alert/'+self.target), patch.object(backend,'_fetchall') as custom, patch.object(backend,'_fetchone',return_value=None):
            self.assertIsNone(backend.get_alert(self.target,['east']))
            custom.assert_not_called()
