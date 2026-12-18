/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Text form of a Snowflake VARIANT value, as returned by the Snowflake JDBC driver.
// It is JSON with these extensions: undefined, NaN, Infinity, -Infinity, and empty array elements.
grammar SnowflakeVariantBase;

standaloneValue
    : value EOF
    ;

value
    : '{' (field (',' field)*)? '}'                                         #object
    | '[' ']'                                                               #emptyArray
    | '[' element (',' element)* ']'                                        #array
    | STRING                                                                #string
    | NUMBER                                                                #number
    | keyword=(TRUE | FALSE | NULL | UNDEFINED | NAN | INFINITY | NEGATIVE_INFINITY) #keyword
    ;

field
    : STRING ':' value
    ;

// an empty element is undefined, as in [1, , 3] or [1, 2,]
element
    : value?
    ;

TRUE: 'true';
FALSE: 'false';
NULL: 'null';
UNDEFINED: 'undefined';
NAN: 'NaN';
INFINITY: 'Infinity';
NEGATIVE_INFINITY: '-Infinity';

STRING
    : '"' (ESCAPE | ~["\\])* '"'
    ;

NUMBER
    : '-'? DIGIT+ ('.' DIGIT+)? EXPONENT?
    ;

fragment ESCAPE
    : '\\' (["\\/bfnrt] | 'u' HEX HEX HEX HEX)
    ;

fragment EXPONENT
    : [eE] [+-]? DIGIT+
    ;

fragment DIGIT
    : [0-9]
    ;

fragment HEX
    : [0-9a-fA-F]
    ;

WS
    : [ \t\r\n]+ -> skip
    ;

// Catch-all for any char not matched by the rules above, so the parser reports it
UNRECOGNIZED
    : .
    ;
