from pathlib import Path
import runpy
import unittest


audit = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/check-plan.py'))
PLAN = '''<!-- owners:start -->
| Users | 1 | Sync | GetUsers GetUserComplete |
| Help | 8 | External | SaveAppLog |
<!-- owners:end -->
<!-- update-owners:start -->
| 1-2,4 | 2 | Messages |
| 3 | 7 | Settlement |
<!-- update-owners:end -->'''
RPCS = {'Users/GetUsers': {'scope': 'Mobile'}, 'Users/GetUserComplete': {'scope': 'Mobile'},
        'Help/SaveAppLog': {'scope': 'Gap'}}


class PlanTests(unittest.TestCase):
    def test_stage_join(self):
        self.assertEqual(audit['ownership'](PLAN, RPCS, dict.fromkeys(range(1, 5))),
                         ({'1': 2, '8': 1}, {'2': 3, '7': 1}))

    def test_drift(self):
        for before, after in [('GetUserComplete', ''), ('GetUserComplete', 'GetUsers'),
                              ('GetUsers', 'GetUnknown'), ('External', 'Command'), ('Sync', 'Query'),
                              ('| 1 |', '| 0 |'), ('1-2,4', '1-2,3'), ('1-2,4', '1,4'),
                              ('1-2,4', '2-1,4'), ('1-2,4', '1-2,5'), ('<!-- owners:end -->', '')]:
            with self.subTest(after=after), self.assertRaises(ValueError):
                audit['ownership'](PLAN.replace(before, after), RPCS, dict.fromkeys(range(1, 5)))
