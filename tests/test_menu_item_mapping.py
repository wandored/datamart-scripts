import importlib
import io
import unittest
from contextlib import redirect_stdout
from datetime import date, datetime
from unittest.mock import call, patch

import pandas as pd

module = importlib.import_module('archive.src.menu-item-mapping')


class EmptyMenuItemMappingTests(unittest.TestCase):
    def test_r365_empty_sales_details_keep_expected_columns(self):
        for sales in ([], [{}], [{'salesTickets': []}],
                      [{'salesTickets': [{'salesDetails': [{'posItem': None}]}]}]):
            with self.subTest(sales=sales), \
                    patch.object(module, 'R365Client'), \
                    patch.object(module, 'get_daily_sales', return_value=sales):
                result = module.get_r365_menu_item_list(
                    pd.DataFrame(columns=['id', 'name']),
                    [{'r365_guid': 'location-1'}], '2026-12-02',
                )
            self.assertTrue(result.empty)
            self.assertEqual(list(result.columns),
                             ['category1', 'category2', 'category3', 'name', 'concept'])

    def test_empty_location_does_not_hide_items_from_other_locations(self):
        casual_sales = [{'salesTickets': [{'salesDetails': [
            {'posItem': {'name': 'Casual - Burger'}},
        ]}]}]
        steakhouse_sales = [{'salesTickets': [{'salesDetails': [
            {'posItem': {'name': 'Steakhouse - Burger'}},
        ]}]}]
        for empty_index in range(3):
            locations = [{'r365_guid': 'casual'}, {'r365_guid': 'steakhouse'}]
            responses = [casual_sales, steakhouse_sales]
            locations.insert(empty_index, {'r365_guid': 'empty'})
            responses.insert(empty_index, [])
            with self.subTest(empty_index=empty_index), \
                    patch.object(module, 'R365Client') as client, \
                    patch.object(module, 'get_daily_sales', side_effect=responses) as fetch:
                result = module.get_r365_menu_item_list(
                    pd.DataFrame(columns=['id', 'name']), locations, '2026-12-02',
                )
            self.assertEqual(fetch.call_args_list, [
                call(client.return_value, '2026-12-02', location['r365_guid'])
                for location in locations
            ])
            self.assertEqual(list(result['name']), ['Burger', 'Burger'])
            self.assertEqual(set(result['concept']), {'Casual', 'Steakhouse'})

    def test_toast_empty_responses_and_locations(self):
        for locations in ([], ['empty']):
            with self.subTest(locations=locations), \
                    patch.object(module, 'ToastClient') as client:
                client.return_value.get_restaurants.return_value = locations
                client.return_value.get_response_data.return_value = []
                result = module.get_toast_menu_item_list()
            self.assertTrue(result.empty)
            self.assertEqual(list(result.columns), ['guid', 'name'])

    def test_toast_empty_location_does_not_hide_other_items(self):
        with patch.object(module, 'ToastClient') as client, \
                patch.object(pd.DataFrame, 'to_csv') as write:
            client.return_value.get_restaurants.return_value = ['empty', 'populated']
            client.return_value.get_response_data.side_effect = [
                [], [{'guid': 'item-1', 'name': 'Burger'}],
            ]
            result = module.get_toast_menu_item_list()
        self.assertEqual(result.to_dict('records'), [{'guid': 'item-1', 'name': 'Burger'}])
        write.assert_called_once()

    def run_main(self, start_date, r365_results, toast_result=None, candidates=None):
        self.enterContext(patch.object(module, 'get_arguments', return_value=start_date))
        clock = self.enterContext(patch.object(module, 'datetime'))
        clock.now.return_value = datetime(2026, 12, 3)
        connection = self.enterContext(patch.object(module, 'DatabaseConnection'))
        connection.return_value.__enter__.return_value.fetchall.return_value = []
        self.enterContext(patch.object(module, 'get_locations', return_value=[]))
        r365 = self.enterContext(patch.object(
            module, 'get_r365_menu_item_list', side_effect=r365_results,
        ))
        toast = self.enterContext(patch.object(
            module, 'get_toast_menu_item_list', return_value=toast_result,
        ))
        clean = self.enterContext(patch.object(module, 'clean_data', return_value=candidates))
        output = io.StringIO()
        with redirect_stdout(output):
            module.main()
        return output.getvalue(), r365, toast, clean

    def test_main_all_dates_empty_skips_toast_and_reports_no_candidates(self):
        output, r365, toast, clean = self.run_main(
            date(2026, 12, 1), [pd.DataFrame(), pd.DataFrame()],
        )
        self.assertEqual([call.args[2] for call in r365.call_args_list],
                         ['2026-12-01', '2026-12-02'])
        toast.assert_not_called()
        clean.assert_not_called()
        self.assertIn('No new menu items found', output)

    def test_main_continues_to_populated_date(self):
        candidates = pd.DataFrame([{'guid': 'item-1', 'name': 'Burger'}])
        output, _, toast, clean = self.run_main(
            date(2026, 12, 1), [pd.DataFrame(), pd.DataFrame([{'name': 'Burger'}])],
            candidates, candidates,
        )
        toast.assert_called_once()
        clean.assert_called_once()
        self.assertIn('Burger', output)
        self.assertNotIn('No new menu items found', output)

    def test_main_empty_toast_reports_no_candidates(self):
        output, _, _, clean = self.run_main(
            date(2026, 12, 2), [pd.DataFrame([{'name': 'Burger'}])],
            pd.DataFrame(columns=['guid', 'name']),
        )
        clean.assert_not_called()
        self.assertIn('No Toast menu items available', output)
        self.assertIn('No new menu items found', output)

    def test_main_no_matches_reports_no_candidates(self):
        output, _, _, clean = self.run_main(
            date(2026, 12, 2), [pd.DataFrame([{'name': 'Burger'}])],
            pd.DataFrame([{'guid': 'item-1', 'name': 'Burger'}]),
            pd.DataFrame(columns=['guid', 'name']),
        )
        clean.assert_called_once()
        self.assertIn('No new menu items found', output)

    def test_main_empty_date_range_reports_no_candidates(self):
        output, r365, toast, _ = self.run_main(date(2026, 12, 3), [])
        r365.assert_not_called()
        toast.assert_not_called()
        self.assertIn('No new menu items found', output)
