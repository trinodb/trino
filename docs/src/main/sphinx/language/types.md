# Data types

Trino has a set of built-in data types, described below. Additional types can be
[provided by plugins](/develop/types).

(type-mapping-overview)=
## Trino type support and mapping

Connectors to data sources are not required to support all Trino data types
described on this page. If there are data types similar to Trino's that are used
on the data source, the connector may map the Trino and remote data types to
each other as needed.

Depending on the connector and the data source, type mapping may apply
in either direction as follows:

- **Data source to Trino** mapping applies to any operation where columns in the
  data source are read by Trino, such as a {doc}`/sql/select` statement, and the
  underlying source data type needs to be represented by a Trino data type.
- **Trino to data source** mapping applies to any operation where the columns
  or expressions in Trino need to be translated into data types or expressions
  compatible with the underlying data source. For example,
  {doc}`/sql/create-table-as` statements specify Trino types that are then
  mapped to types on the remote data source. Predicates like `WHERE` also use
  these mappings in order to ensure that the predicate is translated to valid
  syntax on the remote data source.

Data type support and mappings vary depending on the connector. Refer to the
{doc}`connector documentation </connector>` for more information.

(boolean-data-types)=
## Boolean

### `BOOLEAN`

This type captures boolean values `true` and `false`.

(integer-data-types)=
## Integer

Integer numbers can be expressed as numeric literals in the following formats:

* Decimal integer. Examples are `-7`, `0`, or `3`.
* Hexadecimal integer composed of `0X` or `0x` and the value. Examples are
  `0x0A` for decimal `10` or `0x11` for decimal `17`.
* Octal integer composed of `0O` or `0o` and the value. Examples are `0o40` for
  decimal `32` or `0o11` for decimal `9`.
* Binary integer composed of `0B` or `0b` and the value. Examples are `0b1001`
  for decimal `9` or `0b101010` for decimal `42``.

Underscore characters are ignored within literal values, and can be used to
increase readability. For example, decimal integer `123_456` is equivalent to 
`123456`. Preceding underscores, trailing underscores, and consecutive underscores
are not permitted.

Integers are supported by the following data types.

### `TINYINT`

A 8-bit signed two's complement integer with a minimum value of
`-2^7` or `-0x80` and a maximum value of `2^7 - 1` or `0x7F`.

### `SMALLINT`

A 16-bit signed two's complement integer with a minimum value of
`-2^15` or `-0x8000` and a maximum value of `2^15 - 1` or `0x7FFF`.

### `INTEGER` or `INT`

A 32-bit signed two's complement integer with a minimum value of `-2^31` or
`-0x80000000` and a maximum value of `2^31 - 1` or `0x7FFFFFFF`.  The names
`INTEGER` and `INT` can both be used for this type.

### `BIGINT`

A 64-bit signed two's complement integer with a minimum value of `-2^63` or
`-0x8000000000000000` and a maximum value of `2^63 - 1` or `0x7FFFFFFFFFFFFFFF`.

(floating-point-data-types)=
## Floating-point

Floating-point, fixed-precision numbers can be expressed as numeric literal
using scientific notation such as `1.03e1` and are cast as `DOUBLE` data type.
Underscore characters are ignored within literal values, and can be used to
increase readability. For example, value `123_456.789e4` is equivalent to
`123456.789e4`. Preceding underscores, trailing underscores, consecutive
underscores, and underscores beside the comma (`.`) are not permitted.

### `REAL`

A real is a 32-bit inexact, variable-precision implementing the
IEEE Standard 754 for Binary Floating-Point Arithmetic.

Example literals: `REAL '10.3'`, `REAL '10.3e0'`, `REAL '1.03e1'`

### `DOUBLE`

A double is a 64-bit inexact, variable-precision implementing the
IEEE Standard 754 for Binary Floating-Point Arithmetic.

Example literals: `DOUBLE '10.3'`, `DOUBLE '1.03e1'`, `10.3e0`, `1.03e1`

(number-data-type)=
### `NUMBER`

A floating point, decimal number of unspecified precision of at least 50 decimal digits.
The type supports positive values as small as `1e-100` or smaller, and
values as large as `1e100` or larger.

```sql
SELECT NUMBER '3.1415926535897932384626433832795028841971693993751'
-- 3.1415926535897932384626433832795028841971693993751 without loss of precision

SELECT NUMBER '12345678901234567890123456789012345678901234567890e30'
-- 1.234567890123456789012345678901234567890123456789E+79 without loss of precision
```

The `NUMBER` type supports the special values `Infinity`, `-Infinity`, and `NaN`,
following similar semantics to floating-point types:

```sql
SELECT NUMBER 'Infinity';
-- Infinity

SELECT NUMBER '-Infinity';
-- -Infinity

SELECT NUMBER 'NaN';
-- NaN
```

Division by zero raises a "Division by zero" error:

```sql
SELECT NUMBER '1' / NUMBER '0';
-- ERROR: Division by zero
```

`NaN` is not equal to any value, including itself:

```
SELECT NUMBER 'NaN' = NUMBER 'NaN';
-- false
```

Ordering follows the convention: `-Infinity` < all finite values < `Infinity` < `NaN`.

Example literals: `NUMBER '10.3'`, `NUMBER '1234567890'`,
`NUMBER '1e3'`, `NUMBER 'Infinity'`, `NUMBER 'NaN'`

(exact-numeric-data-types)=
## Exact numeric

Exact numeric values can be expressed as numeric literals such as `1.1`, and
are supported by the `DECIMAL` data type.

Underscore characters are ignored within literal values, and can be used to
increase readability. For example, decimal `123_456.789_123` is equivalent to
`123456.789123`. Preceding underscores, trailing underscores, consecutive
underscores, and underscores beside the comma (`.`) are not permitted.

Leading zeros in literal values are permitted and ignored. For example,
`000123.456` is equivalent to `123.456`.

### `DECIMAL`

A exact decimal number. Precision up to 38 digits is supported but performance
is best up to 18 digits.

The decimal type takes two literal parameters:

- **precision** - total number of digits
- **scale** - number of digits in fractional part. Scale is optional and defaults to 0.

Example type definitions: `DECIMAL(10,3)`, `DECIMAL(20)`

Example literals: `DECIMAL '10.3'`, `DECIMAL '1234567890'`, `1.1`

(string-data-types)=
## String

### `VARCHAR`

Variable length character data with an optional maximum length.

Example type definitions: `varchar`, `varchar(20)`

SQL statements support simple literal, as well as Unicode usage:

- literal string : `'Hello winter !'`
- Unicode string with default escape character: `U&'Hello winter \2603 !'`
- Unicode string with custom escape character: `U&'Hello winter #2603 !' UESCAPE '#'`

A Unicode string is prefixed with `U&` and requires an escape character
before any Unicode character usage with 4 digits. In the examples above
`\2603` and `#2603` represent a snowman character. Long Unicode codes
with 6 digits require usage of the plus symbol before the code. For example,
you need to use `\+01F600` for a grinning face emoji.

Single quotes in string literals can be escaped by using another single quote: 
`'I am big, it''s the pictures that got small!'`

(varchar-collations)=
#### Collations

A `VARCHAR` type can have a collation, a rule for comparing strings, written after the
type:

```sql
CREATE TABLE users (email varchar(320) COLLATE unicode_ci, name varchar COLLATE unicode)
```

The collation decides how values of the type compare, sort, and group. A value is
unchanged by its collation: `'Alice'` and `'ALICE'` are different strings that a
case-insensitive collation considers equal. Without a collation, a `VARCHAR` uses the
default collation, `ucs_basic`, which compares strings by Unicode code point.

Trino supports these collations:

| Name             | Ordering                                         | Distinguishes                   |
| ---------------- | ------------------------------------------------ | ------------------------------- |
| `ucs_basic`      | Unicode code points                              | Every code point                |
| `unicode`        | Unicode Collation Algorithm, CLDR root order     | Base letters, accents, and case |
| `unicode_ci`     | Unicode Collation Algorithm, case-insensitive    | Base letters and accents        |
| `ucs_basic_pad`  | As `ucs_basic`, `PAD SPACE`                      | As `ucs_basic`, except trailing spaces |
| `unicode_pad`    | As `unicode`, `PAD SPACE`                        | As `unicode`, except trailing spaces |
| `unicode_ci_pad` | As `unicode_ci`, `PAD SPACE`                     | As `unicode_ci`, except trailing spaces |

`ucs_basic` and `unicode` are the collations the SQL standard defines for Unicode text.
Trino's `unicode` uses ICU's root collation, the CLDR root order, which differs slightly
from the ISO/IEC 14651 table the standard refers to.
A collation name is an identifier: unquoted, it is case-insensitive, and quoted, it must be
written in lower case. A name that is not in the list is an error.
Use {doc}`/sql/show-collations` to list the names.

The `_pad` collations disregard trailing spaces: they have the `PAD SPACE` pad attribute,
and the others have `NO PAD`. A collation's pad attribute is part of the collation, so
each has its own name:

```sql
CREATE TABLE codes (code varchar(10) COLLATE ucs_basic_pad)
SELECT * FROM t WHERE code COLLATE unicode_ci_pad = 'A1'
```

A `PAD SPACE` collation compares the shorter of two strings as though it were extended
with spaces to the length of the longer. `'A1  '` equals `'A1'`, and grouping and sorting
treat them as one value. Leading and inner spaces remain significant, and so do other
trailing characters: a tab sorts below a space, so `'A1' || chr(9)` sorts before `'A1'`,
as it does for `char` values. `ucs_basic_pad` pads with the space character.
`unicode_pad` and `unicode_ci_pad` pad the collation's weights, so a
character the collation ignores, such as a zero-width space, does not count toward the
padding. Padding weights rather than characters departs from the SQL standard: under
`unicode_ci_pad`, `'a' || chr(8203)` equals `'a '`, though the strings have the same
length. A character with the same weights as a space also counts toward the padding: under
`unicode_ci_pad`, which disregards the difference between a no-break space and a space,
`'a' = 'a' || chr(160)` is true. A `NO PAD` collation distinguishes trailing spaces, but does not make significant
the characters it ignores: under `unicode_ci`, `'a'` and `'a' || chr(8203)` are equal, as
ISO/IEC 14651 requires. Collations that differ only in their pad attribute are different
collations.

Changing a collation uses `x COLLATE unicode`, described in {doc}`/functions/collation`.
Values of different collations never convert implicitly. A cast cannot name a
collation: `CAST(x AS varchar)` has the default collation, and
`CAST(x AS varchar COLLATE unicode)` is an error.

The order and equality a collation produces can change when Trino upgrades the ICU
library it uses; see {ref}`collation-upgrades`.
Only the memory connector stores collated columns. Clients see collated columns as
their type without the collation.

#### Methods

The following instance methods are available on `VARCHAR` values. Each returns a
new value; the receiver is never modified. The related plain function is linked
from each entry.

:::{function} string.length() -> bigint
:noindex: true

Returns the number of Unicode code points in `string`. Related: {func}`length`.

```
SELECT 'Hello, World!'.length();
-- 13
```
:::

:::{function} string.lower() -> varchar
:noindex: true

Returns `string` with every character converted to lower case. Related:
{func}`lower`.

```
SELECT 'HELLO'.lower();
-- hello
```
:::

:::{function} string.upper() -> varchar
:noindex: true

Returns `string` with every character converted to upper case. Related:
{func}`upper`.

```
SELECT 'hello'.upper();
-- HELLO
```
:::

:::{function} string.replace(search) -> varchar
:noindex: true

Returns `string` with every occurrence of the substring `search` removed.
Related: {func}`replace`.

```
SELECT 'a.b.c'.replace('.');
-- abc
```
:::

:::{function} string.replace(search, replacement) -> varchar
:noindex: true

Returns `string` with every occurrence of the substring `search` replaced by
`replacement`. Related: {func}`replace`.

```
SELECT 'a.b.c'.replace('.', '-');
-- a-b-c
```
:::

:::{function} string.reverse() -> varchar
:noindex: true

Returns `string` with its code points in reverse order. Related: {func}`reverse`.

```
SELECT 'Trino'.reverse();
-- onirT
```
:::

:::{function} string.split(delimiter) -> array(varchar)
:noindex: true

Splits `string` on each occurrence of `delimiter` and returns the pieces as an
array. Related: {func}`split`.

```
SELECT 'a,b,c'.split(',');
-- [a, b, c]
```
:::

:::{function} string.split(delimiter, limit) -> array(varchar)
:noindex: true

Splits `string` on `delimiter` into at most `limit` pieces; the last piece holds
the unsplit remainder. Related: {func}`split`.

```
SELECT 'a,b,c'.split(',', 2);
-- [a, b,c]
```
:::

:::{function} string.ends_with(suffix) -> boolean
:noindex: true

Returns `true` when `string` ends with `suffix`, otherwise `false`. Related:
{func}`ends_with`.

```
SELECT 'apple'.ends_with('ple');
-- true
```
:::

:::{function} string.starts_with(prefix) -> boolean
:noindex: true

Returns `true` when `string` begins with `prefix`, otherwise `false`. Related:
{func}`starts_with`.

```
SELECT 'apple'.starts_with('app');
-- true
```
:::

:::{function} string.strpos(substring) -> bigint
:noindex: true

Returns the 1-based index of the first occurrence of `substring` in `string`, or
`0` when it does not occur. Related: {func}`strpos`.

```
SELECT 'hello'.strpos('l');
-- 3
```
:::

:::{function} string.strpos(substring, instance) -> bigint
:noindex: true

Returns the 1-based index of the `instance`-th occurrence of `substring` in
`string`, or `0` when there are fewer than `instance` occurrences. Related:
{func}`strpos`.

```
SELECT 'hello'.strpos('l', 2);
-- 4
```
:::

:::{function} string.substring(start) -> varchar
:noindex: true

Returns the part of `string` from the 1-based index `start` to the end. Related:
{func}`substring`.

```
SELECT 'Trino'.substring(2);
-- rino
```
:::

:::{function} string.substring(start, length) -> varchar
:noindex: true

Returns the `length` code points of `string` beginning at the 1-based index
`start`. Related: {func}`substring`.

```
SELECT 'Trino'.substring(2, 2);
-- ri
```
:::

:::{function} string.translate(from, to) -> varchar
:noindex: true

Returns `string` with each character that occurs in `from` replaced by the
character at the same position in `to`, and removed when `to` is shorter.
Related: {func}`translate`.

```
SELECT 'abcd'.translate('ac', 'xy');
-- xbyd
```
:::

:::{function} string.trim() -> varchar
:noindex: true

Returns `string` with whitespace removed from both ends. Related: {func}`trim`.

```
SELECT '  hi  '.trim();
-- hi
```
:::

:::{function} string.trim(chars) -> varchar
:noindex: true

Returns `string` with any of the characters in `chars` removed from both ends.
Related: {func}`trim`.

```
SELECT '##hi##'.trim('#');
-- hi
```
:::

:::{function} string.ltrim() -> varchar
:noindex: true

Returns `string` with whitespace removed from the start. Related: {func}`ltrim`.
:::

:::{function} string.ltrim(chars) -> varchar
:noindex: true

Returns `string` with any of the characters in `chars` removed from the start.
Related: {func}`ltrim`.
:::

:::{function} string.rtrim() -> varchar
:noindex: true

Returns `string` with whitespace removed from the end. Related: {func}`rtrim`.
:::

:::{function} string.rtrim(chars) -> varchar
:noindex: true

Returns `string` with any of the characters in `chars` removed from the end.
Related: {func}`rtrim`.
:::

:::{function} string.lpad(size, padstring) -> varchar
:noindex: true

Returns `string` padded on the left with copies of `padstring` until it is `size`
code points long, or truncated to `size` when already longer. Related:
{func}`lpad`.

```
SELECT '7'.lpad(3, '0');
-- 007
```
:::

:::{function} string.rpad(size, padstring) -> varchar
:noindex: true

Returns `string` padded on the right with copies of `padstring` until it is
`size` code points long, or truncated to `size` when already longer. Related:
{func}`rpad`.

```
SELECT '7'.rpad(3, '0');
-- 700
```
:::

:::{function} string.to_utf8() -> varbinary
:noindex: true

Returns the UTF-8 encoding of `string` as a `VARBINARY` value. Related:
{func}`to_utf8`.
:::

The following static methods construct `VARCHAR` values:

:::{function} varchar::chr(n) -> varchar
:noindex: true

Returns the one-character string whose only character has Unicode code point `n`.
Related: {func}`chr`.

```
SELECT varchar::chr(65);
-- A
```
:::

:::{function} varchar::from_utf8(binary) -> varchar
:noindex: true

Returns the string decoded from the UTF-8 bytes in `binary`, with invalid byte
sequences replaced by the Unicode replacement character. Related:
{func}`from_utf8`.

```
SELECT varchar::from_utf8(X'48656C6C6F');
-- Hello
```
:::

:::{function} varchar::from_utf8(binary, replace) -> varchar
:noindex: true

Returns the string decoded from the UTF-8 bytes in `binary`, with invalid byte
sequences replaced by the string `replace`. Related: {func}`from_utf8`.
:::

### `CHAR`

Fixed length character data. A `CHAR` type without length specified has a
default length of 1. A `CHAR(x)` value always has a fixed length of `x`
characters. For example, casting `dog` to `CHAR(7)` adds four implicit trailing
spaces.

As with `VARCHAR`, a single quote in a `CHAR` literal can be escaped with
another single quote:

```sql
SELECT CHAR 'All right, Mr. DeMille, I''m ready for my close-up.'
```

Example type definitions: `char`, `char(20)`

#### `CHAR` and `VARCHAR` coercion and comparison

A `CHAR` value implicitly coerces to `VARCHAR`, yielding the value with its
trailing spaces removed (for example `CHAR(7) 'dog'` becomes `VARCHAR 'dog'`,
and `CAST(CHAR(7) 'dog' AS VARCHAR)` returns `'dog'`, not the padded form).
There is no implicit coercion in the other direction.

As a result, comparing a `CHAR` and a `VARCHAR` value follows `VARCHAR`
semantics: the `CHAR` value is coerced to `VARCHAR` (trailing spaces trimmed)
and the two are compared with **no blank padding**, so trailing spaces are
significant. For example `CHAR 'a' = VARCHAR 'a '` is `false`. Comparisons
between two `CHAR` values are unaffected and remain blank-padded.

#### Methods

The following instance methods are available on `CHAR` values. Each returns a
new value; the receiver is never modified.

:::{function} string.length() -> bigint
:noindex: true

Returns the number of Unicode code points in `string`. Related: {func}`length`.
:::

:::{function} string.lower() -> char
:noindex: true

Returns `string` with every character converted to lower case. Related:
{func}`lower`.
:::

:::{function} string.upper() -> char
:noindex: true

Returns `string` with every character converted to upper case. Related:
{func}`upper`.
:::

:::{function} string.reverse() -> char
:noindex: true

Returns `string` with its code points in reverse order. Related: {func}`reverse`.
:::

:::{function} string.substring(start) -> char
:noindex: true

Returns the part of `string` from the 1-based index `start` to the end. Related:
{func}`substring`.
:::

:::{function} string.substring(start, length) -> char
:noindex: true

Returns the `length` code points of `string` beginning at the 1-based index
`start`. Related: {func}`substring`.
:::

:::{function} string.lpad(size, padstring) -> varchar
:noindex: true

Returns `string` padded on the left with copies of `padstring` until it is `size`
code points long, or truncated to `size` when already longer. Related:
{func}`lpad`.
:::

:::{function} string.to_utf8() -> varbinary
:noindex: true

Returns the UTF-8 encoding of `string` as a `VARBINARY` value. Related:
{func}`to_utf8`.
:::
### `VARBINARY`

Variable length binary data.

SQL statements support usage of binary literal data with the prefix `X` or `x`.
The binary data has to use hexadecimal format. For example, the binary form of
`eh?` is `X'65683F'` as you can confirm with the following statement:

```sql
SELECT from_utf8(x'65683F');
```

Binary literals ignore any whitespace characters. For example, the literal
`X'FFFF 0FFF  3FFF FFFF'` is equivalent to `X'FFFF0FFF3FFFFFFF'`.

:::{note}
Binary strings with length are not yet supported: `varbinary(n)`
:::

(json-data-type)=
### `JSON`

JSON value type, which can be a JSON object, a JSON array, a JSON number, a JSON string,
`true`, `false` or `null`.

(variant-data-type)=
### `VARIANT`

A semi-structured value type. A `VARIANT` value can represent any of the following:

- object (key-value structure)
- array
- string
- number (integer, decimal, and floating-point)
- boolean
- null
- date and time values

`VARIANT` is designed for working with semi-structured data efficiently, and is
commonly used with connectors and file formats that support a native variant type.

`VARIANT` differs from {ref}`json-data-type` in that it preserves the full
underlying value type, rather than reducing values to a limited set of JSON
types.

Examples:
```sql
SELECT typeof(CAST(JSON '{"a": 1, "b": [true, null]}' AS VARIANT));
-- variant

SELECT CAST(CAST(JSON '123' AS VARIANT) AS BIGINT);
-- 123
```

`VARIANT` follows the [Apache Iceberg Variant specification](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md).
Trino implements this specification directly, including its type system, value
encoding, and semantics.

This ensures consistent behavior when reading and writing variant values across
systems that support the same specification.

See also {doc}`/functions/variant`

(date-time-data-types)=
## Date and time

See also {doc}`/functions/datetime`

(date-data-type)=
### `DATE`

Calendar date (year, month, day).

Example: `DATE '2001-08-22'`

### `TIME`

`TIME` is an alias for `TIME(3)` (millisecond precision).

### `TIME(P)`

Time of day (hour, minute, second) without a time zone with `P` digits of precision
for the fraction of seconds. A precision of up to 12 (picoseconds) is supported.

Example: `TIME '01:02:03.456'`

(time-with-time-zone-data-type)=
### `TIME WITH TIME ZONE`

Time of day (hour, minute, second, millisecond) with a time zone.
Values of this type are rendered using the time zone from the value.
Time zones are expressed as the numeric UTC offset value:

```
SELECT TIME '01:02:03.456 -08:00';
-- 1:02:03.456-08:00
```

(timestamp-data-type)=
### `TIMESTAMP`

`TIMESTAMP` is an alias for `TIMESTAMP(3)` (millisecond precision).

### `TIMESTAMP(P)`

Calendar date and time of day without a time zone with `P` digits of precision
for the fraction of seconds. A precision of up to 12 (picoseconds) is supported.
This type is effectively a combination of the `DATE` and `TIME(P)` types.

`TIMESTAMP(P) WITHOUT TIME ZONE` is an equivalent name.

Timestamp values can be constructed with the `TIMESTAMP` literal
expression. Alternatively, language constructs such as
`localtimestamp(p)`, or a number of {doc}`date and time functions and
operators </functions/datetime>` can return timestamp values.

Casting to lower precision causes the value to be rounded, and not
truncated. Casting to higher precision appends zeros for the additional
digits.

The following examples illustrate the behavior:

```
SELECT TIMESTAMP '2020-06-10 15:55:23';
-- 2020-06-10 15:55:23

SELECT TIMESTAMP '2020-06-10 15:55:23.383345';
-- 2020-06-10 15:55:23.383345

SELECT typeof(TIMESTAMP '2020-06-10 15:55:23.383345');
-- timestamp(6)

SELECT cast(TIMESTAMP '2020-06-10 15:55:23.383345' as TIMESTAMP(1));
 -- 2020-06-10 15:55:23.4

SELECT cast(TIMESTAMP '2020-06-10 15:55:23.383345' as TIMESTAMP(12));
-- 2020-06-10 15:55:23.383345000000
```

(timestamp-with-time-zone-data-type)=
### `TIMESTAMP WITH TIME ZONE`

`TIMESTAMP WITH TIME ZONE` is an alias for `TIMESTAMP(3) WITH TIME ZONE`
(millisecond precision).

(timestamp-p-with-time-zone-data-type)=
### `TIMESTAMP(P) WITH TIME ZONE`

Instant in time that includes the date and time of day with `P` digits of
precision for the fraction of seconds and with a time zone. Values of this type
are rendered using the time zone from the value. Time zones can be expressed in
the following ways:

- `UTC`, with `GMT`, `Z`, or `UT` usable as aliases for UTC.
- `+hh:mm` or `-hh:mm` with `hh:mm` as an hour and minute offset from UTC.
  Can be written with or without `UTC`, `GMT`, or `UT` as an alias for
  UTC.
- An [IANA time zone name](https://www.iana.org/time-zones).

The following examples demonstrate some of these syntax options:

```
SELECT TIMESTAMP '2001-08-22 03:04:05.321 UTC';
-- 2001-08-22 03:04:05.321 UTC

SELECT TIMESTAMP '2001-08-22 03:04:05.321 -08:30';
-- 2001-08-22 03:04:05.321 -08:30

SELECT TIMESTAMP '2001-08-22 03:04:05.321 GMT-08:30';
-- 2001-08-22 03:04:05.321 -08:30

SELECT TIMESTAMP '2001-08-22 03:04:05.321 America/New_York';
-- 2001-08-22 03:04:05.321 America/New_York
```

### `INTERVAL YEAR TO MONTH`

Span of years and months. The qualifier is one of `YEAR`, `MONTH`, or
`YEAR TO MONTH`.

Example: `INTERVAL '3' MONTH`

### `INTERVAL DAY TO SECOND`

Span of days, hours, minutes, and seconds, down to picosecond resolution. The
qualifier is a single field — `DAY`, `HOUR`, `MINUTE`, or `SECOND` — or a range
such as `DAY TO SECOND` or `HOUR TO MINUTE`. The leading field carries a
[](interval-leading-precision), and a trailing `SECOND` field carries a
[](interval-fractional-seconds-precision).

Example: `INTERVAL '2' DAY`

(interval-leading-precision)=
### Interval leading precision

The leading field of an interval has a *precision*: the maximum number of decimal
digits it may hold, written in parentheses after the field, much like the
precision of a `DECIMAL`.

```
INTERVAL DAY(3)             -- holds up to 999 days
INTERVAL DAY(9) TO SECOND
INTERVAL YEAR(2) TO MONTH
```

The precision comes from one of three sources:

- A **bare qualifier** — written without parentheses, as in `INTERVAL DAY`, an
  interval column type, or a cast target — has the implicit precision `2`, so it
  holds up to 99 of the leading field.
- An **interval literal** infers its precision from the value, so
  `INTERVAL '340' DAY` has the type `INTERVAL DAY(3)`. Inference includes carries
  from rounding fractional seconds: `INTERVAL '9.9999999999995' SECOND` rounds
  to `10` seconds and has type `INTERVAL SECOND(2, 12)`.
- A **derived interval** — the result of interval arithmetic, or of subtracting
  two datetimes — uses the *field maximum*, the precision sufficient to represent
  any value the field can store: `DAY(9)`, `HOUR(10)`, `MINUTE(12)`, `SECOND(13)`,
  `YEAR(9)`, or `MONTH(10)`. For example, `current_timestamp - ts` has the type
  `INTERVAL DAY(9) TO SECOND`.

A value that does not fit the declared leading precision is rejected with an
*interval field overflow* error. For instance, `INTERVAL '340' DAY(2)` and
`CAST('340' AS INTERVAL DAY(2))` both fail because 340 does not fit two digits,
and `CAST(x AS INTERVAL DAY)` fails for any value of 100 days or more.

(interval-fractional-seconds-precision)=
### Interval fractional-seconds precision

When the trailing field of a day-time interval is `SECOND`, it also carries a
*fractional-seconds precision*: the number of digits kept after the decimal point,
from `0` to `12` (picoseconds). It is the second argument of `SECOND`, written
after the leading precision:

```
INTERVAL SECOND(13, 2)        -- two fractional digits
INTERVAL DAY(9) TO SECOND(6)  -- microsecond precision
INTERVAL DAY TO SECOND(12)    -- picosecond precision
```

A `SECOND` *type* written without a fractional precision — a column type or a
cast target such as `CAST(x AS INTERVAL DAY TO SECOND)` — defaults to `6`
(microseconds), so `INTERVAL DAY TO SECOND` is `INTERVAL DAY(2) TO SECOND(6)`. A
qualifier whose trailing field is not `SECOND`, such as `DAY TO MINUTE`, has no
fractional-seconds precision.

An interval *literal* with the single-field `SECOND` qualifier and no fractional
precision infers it from the number of fractional digits in the value:
`INTERVAL '1.123' SECOND` is `INTERVAL SECOND(1, 3)` and `INTERVAL '5'
SECOND` is `INTERVAL SECOND(1, 0)`. (The leading precision is likewise inferred
from the value's whole-part digits.) Composite qualifiers retain the default of
six fractional digits, so `INTERVAL '1 00:00:00.123' DAY TO SECOND` has type
`INTERVAL DAY(1) TO SECOND(6)`.

A value is rounded to its declared precision, with ties toward positive infinity,
and renders with exactly
that many fractional digits:

```sql
SELECT CAST(INTERVAL '1.2345' SECOND(13, 2) AS VARCHAR);  -- 1.23
SELECT CAST(INTERVAL '1.9'    SECOND(13, 0) AS VARCHAR);  -- 2
SELECT CAST(INTERVAL '1.5'    SECOND       AS VARCHAR);   -- 1.5
```

A **derived interval** keeps the fractional-seconds precision of its operands —
the wider of the two for interval arithmetic, and at least six fractional digits
when subtracting two datetimes — so `timestamp(9)` values yield a difference of
type `INTERVAL DAY(9) TO SECOND(9)` that preserves all nine digits.

Casting an interval to `VARCHAR` formats only the fields in its qualifier, so the
string can be cast back to the same interval type. Casting to a qualifier with a
more significant trailing field truncates the discarded fields toward zero. For
example, casting 25 hours to `INTERVAL DAY` produces one day, and casting 13 months
to `INTERVAL YEAR` produces one year.

Multiplication and division preserve the interval qualifier and fractional
precision. Fields below the trailing field are discarded; for example,
`INTERVAL '1' DAY / 2` is zero days. Use a qualifier ending in `SECOND` when the
result must retain fractions of a day.
Results ending in `SECOND` round directly to their fractional precision, with
midpoint ties toward positive infinity.

Within an interval family, common types preserve the range of both operands.
For example, combining `MINUTE(4)` with `HOUR(1)` requires `HOUR(3) TO MINUTE`,
since 9999 minutes contain 166 whole hours.

Fractional seconds in interval literals and strings cast to intervals must
contain only decimal digits, including digits beyond picosecond precision.
Other trailing characters and repeated signs are rejected. Day-time leading-field
overflow reports `NUMERIC_VALUE_OUT_OF_RANGE`, including values too large for a
64-bit integer.

Older stored view and function signatures using the bare `interval day to second`
and `interval year to month` types retain their historical ranges when read:
`DAY(9) TO SECOND(3)` and `YEAR(9) TO MONTH`. Newly declared SQL types use the
defaults above, and newly written type metadata includes explicit precisions.
Readers must support the new syntax to read new parametric interval metadata;
client capability negotiation does not make it readable by older servers.

Stored view, materialized-view, and function bodies also preserve the legacy
meaning of those bare types in casts and declarations. Newly stored SQL makes
its interval type precisions explicit. Interval literals in stored bodies use
the current qualifier, extraction, and arithmetic rules; for example,
`INTERVAL '1' DAY / 2` evaluates to zero days there as well. Refreshing a view and
recreating it from `SHOW CREATE VIEW` preserve its historical cast defaults.
`SHOW CREATE FUNCTION` likewise makes historical interval declarations explicit
so that recreating a function preserves them. `DROP FUNCTION` and
`CREATE OR REPLACE FUNCTION` try the current parameter type defaults first, then
the legacy defaults if no matching function exists. Replacement through the
legacy fallback preserves the existing parameter types; its new body and return
type use current defaults.

This stored-SQL compatibility applies to view, materialized-view, and function
definitions. Row filters, check constraints, and column masks use current SQL
type defaults. Specify interval precisions explicitly in those expressions to
preserve their intended ranges and fractional precision across upgrades.

Day-time intervals store a signed 64-bit count of microseconds, with additional
fractional digits for precisions above six. This has a smaller duration range
than the former millisecond representation: about 292,000 years in either
direction. Timestamp differences outside that range fail with an overflow error.
Older clients receive rounded millisecond values, including interval map keys.

Text conversion rounds the entire fractional input once to the declared precision,
including digits beyond twelve, with ties toward positive infinity. Multiplication
and division by `DOUBLE '1.0'` preserve the interval exactly; other floating-point
scaling can lose precision.

(structural-data-types)=
## Structural

(array-type)=
### `ARRAY`

An array of the given component type.

Example: `ARRAY[1, 2, 3]`

More information in [](/functions/array).

(map-type)=
### `MAP`

A map between the given component types. A map is a collection of key-value
pairs, where each key is associated with a single value. Map keys are required,
while map values can be null.

Example: `MAP(ARRAY['foo', 'bar'], ARRAY[1, 2])`

More information in [](/functions/map).

(row-type)=
### `ROW`

A structure made up of fields that allows mixed types.
The fields may be of any SQL type.

By default, row fields are not named, but names can be assigned.

Example: `CAST(ROW(1, 2e0) AS ROW(x BIGINT, y DOUBLE))`

Named row fields are accessed with field reference operator (`.`).

Example: `CAST(ROW(1, 2.0) AS ROW(x BIGINT, y DOUBLE)).x`

Named or unnamed row fields are accessed by position with the subscript
operator (`[]`). The position starts at `1` and must be a constant.

Example: `ROW(1, 2.0)[1]`

## Network address

(ipaddress-type)=
### `IPADDRESS`

An IP address that can represent either an IPv4 or IPv6 address. Internally,
the type is a pure IPv6 address. Support for IPv4 is handled using the
*IPv4-mapped IPv6 address* range ({rfc}`4291#section-2.5.5.2`).
When creating an `IPADDRESS`, IPv4 addresses will be mapped into that range.
When formatting an `IPADDRESS`, any address within the mapped range will
be formatted as an IPv4 address. Other addresses will be formatted as IPv6
using the canonical format defined in {rfc}`5952`.

Examples: `IPADDRESS '10.0.0.1'`, `IPADDRESS '2001:db8::1'`

## UUID

(uuid-type)=
### `UUID`

This type represents a UUID (Universally Unique IDentifier), also known as a
GUID (Globally Unique IDentifier), using the format defined in {rfc}`4122`.

Example: `UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59'`

## HyperLogLog

Calculating the approximate distinct count can be done much more cheaply than an exact count using the
[HyperLogLog](https://wikipedia.org/wiki/HyperLogLog) data sketch. See {doc}`/functions/hyperloglog`.

(hyperloglog-type)=
### `HyperLogLog`

A HyperLogLog sketch allows efficient computation of {func}`approx_distinct`. It starts as a
sparse representation, switching to a dense representation when it becomes more efficient.

(p4hyperloglog-type)=
### `P4HyperLogLog`

A P4HyperLogLog sketch is similar to {ref}`hyperloglog-type`, but it starts (and remains)
in the dense representation.

## SetDigest

(setdigest-type)=
### `SetDigest`

A SetDigest (setdigest) is a data sketch structure used
in calculating [Jaccard similarity coefficient](https://wikipedia.org/wiki/Jaccard_index)
between two sets.

SetDigest encapsulates the following components:

- [HyperLogLog](https://wikipedia.org/wiki/HyperLogLog)
- [MinHash with a single hash function](http://wikipedia.org/wiki/MinHash#Variant_with_a_single_hash_function)

The HyperLogLog structure is used for the approximation of the distinct elements
in the original set.

The MinHash structure is used to store a low memory footprint signature of the original set.
The similarity of any two sets is estimated by comparing their signatures.

SetDigests are additive, meaning they can be merged together.

## Quantile digest

(qdigest-type)=
### `QDigest`

A quantile digest (qdigest) is a summary structure which captures the approximate
distribution of data for a given input set, and can be queried to retrieve approximate
quantile values from the distribution.  The level of accuracy for a qdigest
is tunable, allowing for more precise results at the expense of space.

A qdigest can be used to give approximate answer to queries asking for what value
belongs at a certain quantile.  A useful property of qdigests is that they are
additive, meaning they can be merged together without losing precision.

A qdigest may be helpful whenever the partial results of `approx_percentile`
can be reused.  For example, one may be interested in a daily reading of the 99th
percentile values that are read over the course of a week.  Instead of calculating
the past week of data with `approx_percentile`, `qdigest`s could be stored
daily, and quickly merged to retrieve the 99th percentile value.

## T-Digest

(tdigest-type)=
### `TDigest`

A T-digest (tdigest) is a summary structure which, similarly to qdigest, captures the
approximate distribution of data for a given input set. It can be queried to retrieve
approximate quantile values from the distribution.

TDigest has the following advantages compared to QDigest:

- higher performance
- lower memory usage
- higher accuracy at high and low percentiles

T-digests are additive, meaning they can be merged together.
