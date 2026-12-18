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
package io.trino.plugin.snowflake;

import io.airlift.slice.Slice;
import io.trino.spi.variant.Variant;
import org.antlr.v4.runtime.ANTLRErrorListener;
import org.antlr.v4.runtime.BailErrorStrategy;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.DefaultErrorStrategy;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.atn.PredictionMode;
import org.antlr.v4.runtime.misc.ParseCancellationException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;

/**
 * Parses the text form of a Snowflake VARIANT value, as returned by the Snowflake JDBC driver.
 * The grammar is in {@code SnowflakeVariantBase.g4}.
 * Numbers without an exponent are Snowflake fixed-point numbers, numbers with an exponent are doubles.
 */
final class SnowflakeVariantParser
{
    private static final int MAX_DECIMAL_PRECISION = 38;

    private static final ANTLRErrorListener ERROR_LISTENER = new BaseErrorListener()
    {
        @Override
        public void syntaxError(Recognizer<?, ?> recognizer, Object offendingSymbol, int line, int charPositionInLine, String message, RecognitionException e)
        {
            throw new IllegalArgumentException("Invalid Snowflake VARIANT value at line %s:%s: %s".formatted(line, charPositionInLine, message), e);
        }
    };

    private SnowflakeVariantParser() {}

    public static Variant parseVariant(String text)
    {
        try {
            SnowflakeVariantBaseLexer lexer = new SnowflakeVariantBaseLexer(CharStreams.fromString(text));
            SnowflakeVariantBaseParser parser = new SnowflakeVariantBaseParser(new CommonTokenStream(lexer));
            lexer.removeErrorListeners();
            lexer.addErrorListener(ERROR_LISTENER);
            parser.removeErrorListeners();

            SnowflakeVariantBaseParser.StandaloneValueContext tree;
            try {
                // first, try parsing with potentially faster SLL mode
                parser.getInterpreter().setPredictionMode(PredictionMode.SLL);
                parser.setErrorHandler(new BailErrorStrategy());
                tree = parser.standaloneValue();
            }
            catch (ParseCancellationException e) {
                // if we fail, parse with LL mode to get the error
                parser.reset();
                parser.getInterpreter().setPredictionMode(PredictionMode.LL);
                parser.setErrorHandler(new DefaultErrorStrategy());
                parser.addErrorListener(ERROR_LISTENER);
                tree = parser.standaloneValue();
            }
            return new VariantBuilder().visit(tree.value());
        }
        catch (StackOverflowError e) {
            throw new IllegalArgumentException("Snowflake VARIANT value is nested too deeply");
        }
    }

    private static class VariantBuilder
            extends SnowflakeVariantBaseBaseVisitor<Variant>
    {
        @Override
        public Variant visitObject(SnowflakeVariantBaseParser.ObjectContext context)
        {
            Map<Slice, Variant> fields = new LinkedHashMap<>();
            for (SnowflakeVariantBaseParser.FieldContext field : context.field()) {
                Slice name = utf8Slice(decodeString(field.STRING().getSymbol()));
                if (fields.put(name, visit(field.value())) != null) {
                    throw error(field.start, "Duplicate field name: " + name.toStringUtf8());
                }
            }
            return Variant.ofObject(fields);
        }

        @Override
        public Variant visitEmptyArray(SnowflakeVariantBaseParser.EmptyArrayContext context)
        {
            return Variant.ofArray(List.of());
        }

        @Override
        public Variant visitArray(SnowflakeVariantBaseParser.ArrayContext context)
        {
            List<Variant> elements = new ArrayList<>();
            for (SnowflakeVariantBaseParser.ElementContext element : context.element()) {
                // Variant has no undefined value, so an empty element is read as null
                elements.add(element.value() == null ? Variant.NULL_VALUE : visit(element.value()));
            }
            return Variant.ofArray(elements);
        }

        @Override
        public Variant visitString(SnowflakeVariantBaseParser.StringContext context)
        {
            return Variant.ofString(decodeString(context.STRING().getSymbol()));
        }

        @Override
        public Variant visitNumber(SnowflakeVariantBaseParser.NumberContext context)
        {
            String number = context.NUMBER().getText();
            BigDecimal decimal = new BigDecimal(number);
            if (number.indexOf('e') >= 0 || number.indexOf('E') >= 0) {
                return Variant.ofDouble(decimal.doubleValue());
            }
            if (decimal.scale() == 0) {
                BigInteger integer = decimal.unscaledValue();
                if (integer.bitLength() < Integer.SIZE) {
                    return Variant.ofInt(integer.intValue());
                }
                if (integer.bitLength() < Long.SIZE) {
                    return Variant.ofLong(integer.longValue());
                }
            }
            if (decimal.precision() > MAX_DECIMAL_PRECISION || decimal.scale() > MAX_DECIMAL_PRECISION) {
                return Variant.ofDouble(decimal.doubleValue());
            }
            return Variant.ofDecimal(decimal);
        }

        @Override
        public Variant visitKeyword(SnowflakeVariantBaseParser.KeywordContext context)
        {
            return switch (context.keyword.getType()) {
                case SnowflakeVariantBaseLexer.TRUE -> Variant.ofBoolean(true);
                case SnowflakeVariantBaseLexer.FALSE -> Variant.ofBoolean(false);
                // Variant has no undefined value, so it is read as null
                case SnowflakeVariantBaseLexer.NULL, SnowflakeVariantBaseLexer.UNDEFINED -> Variant.NULL_VALUE;
                case SnowflakeVariantBaseLexer.NAN -> Variant.ofDouble(Double.NaN);
                case SnowflakeVariantBaseLexer.INFINITY -> Variant.ofDouble(Double.POSITIVE_INFINITY);
                case SnowflakeVariantBaseLexer.NEGATIVE_INFINITY -> Variant.ofDouble(Double.NEGATIVE_INFINITY);
                default -> throw new IllegalStateException("Unexpected keyword: " + context.keyword.getText());
            };
        }
    }

    // The lexer accepts only valid escapes, so the token text is well-formed
    private static String decodeString(Token token)
    {
        String text = token.getText();
        StringBuilder builder = new StringBuilder(text.length());
        int end = text.length() - 1;
        for (int position = 1; position < end; position++) {
            char current = text.charAt(position);
            if (current != '\\') {
                builder.append(current);
                continue;
            }
            char escaped = text.charAt(++position);
            switch (escaped) {
                case 'b' -> builder.append('\b');
                case 'f' -> builder.append('\f');
                case 'n' -> builder.append('\n');
                case 'r' -> builder.append('\r');
                case 't' -> builder.append('\t');
                case 'u' -> {
                    builder.append((char) Integer.parseInt(text, position + 1, position + 5, 16));
                    position += 4;
                }
                default -> builder.append(escaped);
            }
        }
        return builder.toString();
    }

    private static IllegalArgumentException error(Token token, String message)
    {
        return new IllegalArgumentException("Invalid Snowflake VARIANT value at line %s:%s: %s".formatted(token.getLine(), token.getCharPositionInLine(), message));
    }
}
