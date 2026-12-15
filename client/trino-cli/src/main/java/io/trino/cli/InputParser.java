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
package io.trino.cli;

import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableSet;
import io.trino.cli.lexer.StatementSplitter;
import org.jline.reader.EOFError;
import org.jline.reader.ParsedLine;
import org.jline.reader.Parser;
import org.jline.reader.SyntaxError;
import org.jline.reader.impl.DefaultParser;

import java.util.Set;

import static com.google.common.base.CharMatcher.whitespace;
import static io.trino.cli.Console.STATEMENT_DELIMITERS;
import static java.util.Locale.ENGLISH;
import static org.jline.reader.Parser.ParseContext.COMPLETE;

public class InputParser
        implements Parser
{
    private static final Set<String> SPECIAL = ImmutableSet.of("exit", "quit", "history", "help", "clear");

    @Override
    public ParsedLine parse(String line, int cursor, ParseContext context)
            throws SyntaxError
    {
        if (context == COMPLETE) {
            return new CompletionParser().parse(line, cursor, context);
        }

        String command = whitespace().trimFrom(line);
        if (command.isEmpty() || SPECIAL.contains(command.toLowerCase(ENGLISH))) {
            return new DefaultParser().parse(line, cursor, context);
        }

        StatementSplitter splitter = new StatementSplitter(line, STATEMENT_DELIMITERS);
        if (splitter.getCompleteStatements().isEmpty()) {
            throw new EOFError(-1, -1, null);
        }

        return new DefaultParser().parse(line, cursor, context);
    }

    @Override
    public boolean isEscapeChar(char ch)
    {
        return false;
    }

    /**
     * Splits words on whitespace and SQL punctuation, so that completion
     * replaces only the identifier at the cursor and keeps text such as {@code ,} and {@code )}.
     * Quotes are kept in the words, so completers can detect quoted text.
     */
    private static class CompletionParser
            extends DefaultParser
    {
        private static final CharMatcher DELIMITERS = whitespace().or(CharMatcher.anyOf(",;()[]=<>!+-*/%|"));

        public CompletionParser()
        {
            quoteChars(new char[0]);
            escapeChars(new char[0]);
        }

        @Override
        public boolean isDelimiterChar(CharSequence buffer, int position)
        {
            return DELIMITERS.matches(buffer.charAt(position));
        }
    }
}
