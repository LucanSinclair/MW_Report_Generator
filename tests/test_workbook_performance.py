import io
import unittest
import zipfile
from unittest.mock import patch

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill

import assessment_workbook as workbook


class WorkbookOutputTests(unittest.TestCase):
    def test_bulk_rows_preserve_original_workbook_contents(self):
        append_row = workbook._append_row

        def original_append(ws, values, **kwargs):
            # The original implementation discovers the next row on every call.
            return append_row(ws, values)

        def export():
            wb = Workbook()
            ws = wb.active
            ws.append(['Existing content'])
            rows = [
                [i, workbook.LinkValue('Photo', f'file:///survey/{i}.jpg'),
                 '=1+2', None, 'X' if i % 2 else '']
                for i in range(200)
            ]
            rows.insert(3, [])
            rows.insert(5, [None] * 5)
            workbook._populate_sheet(
                ws, ['PointID', 'Photo', 'Formula', 'Blank', 'Assessed_2026'], rows,
                header_fill=PatternFill('solid', fgColor='1F6D49'),
                header_font=Font(bold=True, color='FFFFFF'),
            )
            workbook._highlight_current_year_columns(
                ws, 2026, PatternFill('solid', fgColor='DDF2E5'), Font(bold=True)
            )
            output = io.BytesIO()
            wb.save(output)
            with zipfile.ZipFile(output) as archive:
                return {name: archive.read(name) for name in archive.namelist()
                        if name != 'docProps/core.xml'}

        expected = None
        with patch.object(workbook, '_append_row', original_append):
            expected = export()
        self.assertEqual(export(), expected)


if __name__ == '__main__':
    unittest.main()
