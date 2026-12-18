from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock
from src.update_weekly_recipe_costs import publish_recipe_lines


class PublicationBatches(TestCase):
    def test_per_store(self):
        db = Mock()
        db.fetchall.return_value = [dict(restaurant_id=n, expected=12) for n in (1, 7)]
        db.cur = SimpleNamespace(rowcount=12)
        publish_recipe_lines(db, 'INSERT INTO lines SELECT * FROM stage')
        inserts = [c.args for c in db.execute.call_args_list if c.args[0].startswith('INSERT')]
        self.assertEqual([p for sql, p in inserts], [(1,), (7,)])
        self.assertTrue(all('WHERE restaurant_id = %s' in sql for sql, p in inserts))
        db.commit.assert_not_called()

    def test_missing_or_partial(self):
        db = Mock()
        db.cur = SimpleNamespace(rowcount=1)
        for rows in ([], [dict(restaurant_id=1, expected=2)]):
            db.fetchall.return_value = rows
            with self.assertRaises(ValueError):
                publish_recipe_lines(db, 'INSERT INTO lines SELECT * FROM stage')
