import importlib
import io
from http.client import RemoteDisconnected
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, call, patch

import pandas as pd
import requests
from urllib3.exceptions import ProtocolError

from db_utils.r365_utils import R365Client
from db_utils.r365_importers import get_vendor_invoices
from test_r365_invoice_sync import module

mapping = importlib.import_module('archive.src.menu-item-mapping')


def response(payload):
    result = Mock(content=b'json')
    result.json.return_value = payload
    return result


class ClientTimeoutTests(unittest.TestCase):
    def setUp(self):
        self.client = object.__new__(R365Client)
        self.client.base_url = 'https://example.test/public'
        self.client.session = Mock()
        self.sleep = self.enterContext(patch('db_utils.r365_utils.time.sleep'))
        self.output = io.StringIO()
        self.enterContext(redirect_stdout(self.output))

    def test_timeout_retries_identical_request_then_returns_data(self):
        self.client.session.request.side_effect = [
            requests.ReadTimeout(), requests.ConnectTimeout(), response({'items': [1]}),
        ]
        result = self.client.request('GET', '/v1/inventory/invoices', params={'dateStart': '2026-09-30'})
        self.assertEqual(result, {'items': [1]})
        calls = self.client.session.request.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[1], calls[2])
        self.assertEqual(self.sleep.call_args_list, [call(2), call(4)])
        self.assertIn('attempt 3/3', self.output.getvalue())

    def test_continuation_timeout_does_not_restart_or_duplicate_pages(self):
        self.client.session.request.side_effect = [
            response({'items': [1], 'nextLink': '/public/next?continuationToken=private'}),
            requests.ReadTimeout(), response({'items': [2]}),
        ]
        self.assertEqual(self.client.get_resource('inventory', 'invoices'), [1, 2])
        calls = self.client.session.request.call_args_list
        self.assertEqual(calls[1], calls[2])
        self.assertNotEqual(calls[0], calls[1])
        self.assertNotIn('private', self.output.getvalue())
        self.sleep.assert_called_once_with(2)

    def test_remote_disconnect_and_timeout_share_the_get_retry_limit(self):
        disconnected = requests.ConnectionError(ProtocolError(
            'Connection aborted.', RemoteDisconnected('Remote end closed connection without response'),
        ))
        self.client.session.request.side_effect = [
            disconnected, requests.ReadTimeout(), response({'items': [1]}),
        ]
        result = self.client.request('GET', '/v1/sales/daily-sales',
                                     params={'businessDate': '2026-11-25', 'location': 'location-1'})
        self.assertEqual(result, {'items': [1]})
        calls = self.client.session.request.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(calls[1], calls[2])
        self.assertEqual(self.sleep.call_args_list, [call(2), call(4)])
        self.assertIn('connection failed', self.output.getvalue())
        self.assertIn('timed out', self.output.getvalue())


    def test_mapping_continuation_disconnect_recovers_without_duplicate_items(self):
        def sales_page(name, next_link=None):
            return response({'data': {'salesTickets': [{'salesDetails': [
                {'posItem': {'name': name}},
            ]}]}, 'nextLink': next_link})

        self.client.session.request.side_effect = [
            sales_page('Casual - First', '/public/next?continuationToken=private'),
            requests.ConnectionError('private transport details'), sales_page('Casual - Second'),
        ]
        with patch.object(mapping, 'R365Client', return_value=self.client):
            result = mapping.get_r365_menu_item_list(
                pd.DataFrame(columns=['name']), [{'r365_guid': 'location-1'}], '2026-11-25',
            )
        self.assertEqual(list(result['name']), ['First', 'Second'])
        calls = self.client.session.request.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0].kwargs['params'],
                         {'businessDate': '2026-11-25', 'location': 'location-1'})
        self.assertEqual(calls[1], calls[2])
        self.assertIsNone(calls[1].kwargs['params'])
        self.sleep.assert_called_once_with(2)
        self.assertNotIn('private', self.output.getvalue())


    def test_exhausted_mapping_continuation_disconnect_does_not_return_partial_items(self):
        error = requests.ConnectionError('private transport details')
        self.client.session.request.side_effect = [
            response({'data': {'salesTickets': [{'salesDetails': [
                {'posItem': {'name': 'Casual - Partial item'}},
            ]}]}, 'nextLink': '/public/next'}),
            error, error, error,
        ]
        with patch.object(mapping, 'R365Client', return_value=self.client), \
                self.assertRaises(requests.ConnectionError) as caught:
            mapping.get_r365_menu_item_list(
                pd.DataFrame(columns=['name']), [{'r365_guid': 'location-1'}], '2026-11-25',
            )
        self.assertIs(caught.exception, error)
        self.assertEqual(self.client.session.request.call_count, 4)
        self.assertEqual(self.sleep.call_args_list, [call(2), call(4)])
        self.assertNotIn('private', self.output.getvalue())


    def test_http_continuation_keeps_https_and_opaque_query_through_retries(self):
        query = 'continuationToken=a%2Fb%2B%3D&filter=x+y&filter=z'
        self.client.session.request.side_effect = [
            response({'items': [1], 'nextLink':
                      f'http://example.test/public/v1/accounting/gl-accounts?{query}'}),
            requests.ConnectTimeout(), response({'items': [2]}),
        ]
        self.assertEqual(self.client.get_resource('accounting', 'gl-accounts'), [1, 2])
        calls = self.client.session.request.call_args_list
        self.assertEqual(calls[1].kwargs['url'],
                         f'https://example.test/public/v1/accounting/gl-accounts?{query}')
        self.assertIsNone(calls[1].kwargs['params'])
        self.assertEqual(calls[1], calls[2])
        self.assertNotIn(query, self.output.getvalue())

    def test_http_default_port_links_use_configured_https_origin(self):
        self.client.session.request.return_value = response({'items': []})
        for base in ('https://example.test/public', 'https://example.test:8443/public'):
            self.client.base_url = base
            for port in ('', ':80'):
                with self.subTest(base=base, port=port):
                    self.client.request('GET', f'http://example.test{port}/public/next?token=opaque')
                    self.assertEqual(self.client.session.request.call_args.kwargs['url'],
                                     f'{base}/next?token=opaque')

    def test_other_absolute_links_keep_existing_routing(self):
        self.client.session.request.return_value = response({'items': []})
        for endpoint in (
            'https://example.test/public/next?token=opaque',
            'http://other.test/public/next?token=opaque',
            'http://example.test:8080/public/next?token=opaque',
        ):
            with self.subTest(endpoint=endpoint):
                self.client.request('GET', endpoint)
                self.assertEqual(self.client.session.request.call_args.kwargs['url'], endpoint)
        self.client.base_url = 'http://example.test/public'
        endpoint = 'http://example.test/public/next?token=opaque'
        self.client.request('GET', endpoint)
        self.assertEqual(self.client.session.request.call_args.kwargs['url'], endpoint)

    def test_exhausted_continuation_timeout_prevents_partial_invoice_writes(self):
        error = requests.ReadTimeout('timeout')
        self.client.session.request.side_effect = [
            response({'items': [{'id': 'not processed'}], 'nextLink': '/public/next'}),
            error, error, error,
        ]
        with patch.object(module, 'DatabaseConnection') as db, \
                self.assertRaises(requests.ReadTimeout) as caught:
            module.sync_vendor_invoices(self.client, '2026-09-30', '2026-10-06')
        self.assertIs(caught.exception, error)
        self.assertEqual(self.client.session.request.call_count, 4)
        self.assertEqual(self.sleep.call_count, 2)
        db.assert_not_called()

    def test_writes_are_not_retried(self):
        for method in ('POST', 'PATCH', 'PUT', 'DELETE'):
            for error in (requests.ReadTimeout(), requests.ConnectionError()):
                with self.subTest(method=method, error=type(error).__name__):
                    self.client.session.request.reset_mock()
                    self.client.session.request.side_effect = error
                    with self.assertRaises(type(error)):
                        self.client.request(method, '/v1/resource', json={'value': 1})
                    self.client.session.request.assert_called_once()
        self.sleep.assert_not_called()

    def test_invoice_timeout_and_small_pages_persist_through_continuation_retries(self):
        self.client.session.request.side_effect = [
            response({'items': [1], 'nextLink': '/public/next?continuationToken=private'}),
            requests.ReadTimeout(), response({'items': [2]}),
        ]
        self.assertEqual(get_vendor_invoices(
            self.client, modified_on_start='2026-10-07T00:00:00-04:00',
            modified_on_end='2026-10-07T23:59:59.999999-04:00',
        ), [1, 2])
        calls = self.client.session.request.call_args_list
        self.assertEqual(calls[0].kwargs['params']['pageSize'], 50)
        self.assertEqual(calls[0].kwargs['params']['modifiedOnStart'], '2026-10-07T00:00:00-04:00')
        self.assertNotIn('request_timeout', calls[0].kwargs['params'])
        for attempt in calls:
            self.assertEqual(attempt.kwargs['timeout'], (15, 180))
        self.assertIsNone(calls[1].kwargs['params'])
        self.assertEqual(calls[1], calls[2])
        self.assertNotIn('private', self.output.getvalue())

    def test_other_endpoints_keep_default_timeout(self):
        self.client.session.request.return_value = response({'items': []})
        self.client.get_resource('core', 'locations')
        self.assertEqual(self.client.session.request.call_args.kwargs['timeout'], 60)

    def test_http_errors_are_not_treated_as_timeouts(self):
        result = response({})
        result.raise_for_status.side_effect = requests.HTTPError()
        self.client.session.request.return_value = result
        with self.assertRaises(requests.HTTPError):
            self.client.request('GET', '/v1/resource')
        self.client.session.request.assert_called_once()
        self.sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
