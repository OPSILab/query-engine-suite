import { describe, expect, it } from 'vitest';
import { exportFileName, flatten, rowsOf, toCsv, toJson } from './export-results';

describe('download of the results (CSV / JSON)', () => {
  it('flatten: dotted paths, arrays as values', () => {
    expect(flatten({ a: 1, b: { c: 2, d: { e: [1, 2] } }, f: {} })).toEqual({ a: 1, 'b.c': 2, 'b.d.e': [1, 2], f: '' });
    expect(flatten(5)).toEqual({ value: 5 });
  });

  it('rows: a table (list of objects) one row per object; a document one row; a list of values one row each', () => {
    expect(rowsOf([{ a: 1 }, { b: { c: 2 } }])).toEqual([{ a: 1 }, { 'b.c': 2 }]);
    expect(rowsOf({ a: 1 })).toEqual([{ a: 1 }]);
    expect(rowsOf(['x', 2])).toEqual([{ value: 'x' }, { value: 2 }]);
  });

  it('CSV: the union of the columns, quoting, arrays, _collection with more cards, BOM', () => {
    const csv = toCsv([
      { name: 'a', collection: 'Sources', element: { name: 'a', tags: ['x', 'y'], note: 'say "hi", bye', nested: { k: 1 } } },
      { name: 'b', collection: 'Datapoints', element: { name: 'b', value: 3, rows: [{ r: 1 }] } },
    ]);
    expect(csv).toBe('﻿' + [
      '_collection,name,tags,note,nested.k,value,rows',
      'Sources,a,x; y,"say ""hi"", bye",1,,',
      'Datapoints,b,,,,3,"[{""r"":1}]"',
      ''].join('\r\n'));
    // one card, a table: its rows, no _collection
    expect(toCsv([{ name: 'stats', element: [{ geo: 'IT', count: 2 }, { geo: 'FR', count: 1 }] }])).toBe('﻿geo,count\r\nIT,2\r\nFR,1\r\n');
  });

  it('JSON: one card its element; more cards their elements, with _collection', () => {
    expect(JSON.parse(toJson([{ element: [{ a: 1 }] }]))).toEqual([{ a: 1 }]);
    expect(JSON.parse(toJson([{ collection: 'Sources', element: { a: 1 } }, { element: 5 }]))).toEqual([{ _collection: 'Sources', a: 1 }, 5]);
  });

  it('the file name: local date and time', () => {
    expect(exportFileName('csv', new Date(2026, 11, 4, 9, 5, 7))).toBe('query-results-20261204-090507.csv');
  });
});
