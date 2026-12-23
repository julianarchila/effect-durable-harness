/** Excel files in and out, for the evaluation: rows to a workbook, and a workbook's cells back. */
import * as Predicate from "effect/Predicate";
import ExcelJS from "exceljs";

export type Cell = string | number | null;
export type Rows = ReadonlyArray<ReadonlyArray<Cell>>;

export const write = async (sheets: Readonly<Record<string, Rows>>): Promise<Uint8Array> => {
  const book = new ExcelJS.Workbook();
  for (const [name, rows] of Object.entries(sheets)) {
    const sheet = book.addWorksheet(name);
    for (const row of rows) {
      sheet.addRow(
        // `=…` is a formula, as typed in Excel.
        row.map((cell) =>
          Predicate.isString(cell) && cell.startsWith("=") ? { formula: cell.slice(1) } : cell,
        ),
      );
    }
  }
  return new Uint8Array(await book.xlsx.writeBuffer());
};

/** Each sheet's rows; a formula reads as `=…`, a date as its ISO day. */
export const read = async (bytes: Uint8Array): Promise<Record<string, Array<Array<Cell>>>> => {
  const book = new ExcelJS.Workbook();
  await book.xlsx.load(Uint8Array.from(bytes).buffer);
  return Object.fromEntries(
    book.worksheets.map((sheet) => {
      const rows: Array<Array<Cell>> = [];
      sheet.eachRow((row) => {
        const cells: Array<Cell> = [];
        row.eachCell({ includeEmpty: true }, (cell) => cells.push(valueOf(cell)));
        rows.push(cells);
      });
      return [sheet.name, rows];
    }),
  );
};

const valueOf = (cell: ExcelJS.Cell): Cell => {
  if (cell.formula) return `=${cell.formula}`;
  const { value } = cell;
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return value.toISOString().slice(0, 10);
  return Predicate.isNumber(value) ? value : cell.text;
};
