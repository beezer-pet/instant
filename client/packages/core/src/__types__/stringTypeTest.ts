import { i } from '../index.ts';
import type { DataAttrDef, InstaQLEntity } from '../index.ts';
import type { Equal, Expect } from './typeUtils.ts';

// These tests just check types. See `type _cases = ` for the test cases.

const schema = i.schema({
  entities: {
    tbl: i.entity({
      bare: i.string(),
      indexed: i.string().indexed(),
      optional: i.string().optional(),
      oneOf: i.string<'a' | 'b'>(),
    }),
  },
});

const alone = i.entity({ bare: i.string() });

type Row = InstaQLEntity<typeof schema, 'tbl'>;
type ValueOf<Attr> =
  Attr extends DataAttrDef<infer V, any, any, any> ? V : never;

type _cases = [
  Expect<Equal<Row['bare'], string>>,
  Expect<Equal<Row['indexed'], string>>,
  Expect<Equal<Row['optional'], string | undefined>>,
  Expect<Equal<Row['oneOf'], 'a' | 'b'>>,
  Expect<Equal<ValueOf<(typeof alone)['attrs']['bare']>, string>>,
];
