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
package io.trino.sql.planner.verifier;

import com.microsoft.z3.BitVecNum;
import com.microsoft.z3.BoolExpr;
import com.microsoft.z3.Context;
import com.microsoft.z3.Expr;
import com.microsoft.z3.Model;
import com.microsoft.z3.Params;
import com.microsoft.z3.Solver;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.verifier.PlanEncoder.SymbolicTable;
import io.trino.sql.planner.verifier.SymbolicRelation.Row;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.verifier.Verdict.Kind.EQUIVALENT;
import static io.trino.sql.planner.verifier.Verdict.Kind.NEW_FAILURE;
import static io.trino.sql.planner.verifier.Verdict.Kind.UNKNOWN;
import static io.trino.sql.planner.verifier.Verdict.Kind.WRONG_ROWS;
import static java.util.stream.Collectors.joining;

/**
 * Proves that a plan can replace another one, for all tables with up to a number of rows, or finds tables for which it cannot.
 * <p>
 * The new plan has to return the same bag of rows, and must not fail if the original plan does not. It may succeed if the
 * original plan fails, because an optimizer can leave out work that no result depends on. A wrong rewrite usually goes wrong
 * for one or two rows per table already, which is why a small bound finds it. Above the bound nothing is proven.
 */
public final class PlanVerifier
{
    // Stops a proof that is too hard for the solver, after about 20 seconds. The same proof takes the same number of steps on
    // every machine, which is not true for its time.
    private static final int MAX_SOLVER_STEPS = 100_000_000;

    private final int maxTableRows;

    /**
     * @param maxTableRows the number of rows that each table can have
     */
    public PlanVerifier(int maxTableRows)
    {
        checkArgument(maxTableRows > 0, "maxTableRows must be positive");
        this.maxTableRows = maxTableRows;
    }

    /**
     * Compares the columns of the plans by position
     */
    public Verdict verify(PlanNode original, PlanNode replacement)
    {
        // Small tables are faster, and a counterexample with few rows is easier to understand
        Verdict verdict = verify(original, replacement, 1);
        for (int rows = 2; rows <= maxTableRows && (verdict.kind() == EQUIVALENT || verdict.kind() == UNKNOWN); rows++) {
            verdict = verify(original, replacement, rows);
        }
        return verdict;
    }

    private Verdict verify(PlanNode original, PlanNode replacement, int tableRows)
    {
        long start = System.nanoTime();
        try (Context context = new Context()) {
            Formulas formulas = new Formulas(context);
            PlanEncoder encoder = new PlanEncoder(formulas, tableRows);
            SymbolicRelation expected = encoder.encode(original);
            SymbolicRelation actual = encoder.encode(replacement);

            Solver solver = context.mkSolver("QF_BV");
            Params parameters = context.mkParams();
            parameters.add("rlimit", MAX_SOLVER_STEPS);
            solver.setParameters(parameters);
            solver.add(formulas.assumptions().toArray(BoolExpr[]::new));
            solver.add(formulas.not(expected.fails()));

            BoolExpr differs = differs(formulas, expected, original.getOutputSymbols(), actual, replacement.getOutputSymbols());
            for (Verdict.Kind kind : List.of(WRONG_ROWS, NEW_FAILURE)) {
                solver.push();
                solver.add(switch (kind) {
                    case WRONG_ROWS -> formulas.and(formulas.not(actual.fails()), differs);
                    case NEW_FAILURE -> actual.fails();
                    case EQUIVALENT, UNKNOWN -> throw new IllegalArgumentException();
                });
                switch (solver.check()) {
                    case UNSATISFIABLE -> {}
                    case UNKNOWN -> {
                        return new Verdict(UNKNOWN, tableRows, elapsed(start), Optional.empty());
                    }
                    case SATISFIABLE -> {
                        Model model = solver.getModel();
                        return new Verdict(kind, tableRows, elapsed(start), Optional.of(describe(model, encoder, expected, original, actual, replacement)));
                    }
                }
                solver.pop();
            }

            // A proof about plans that never return a row says nothing, so it is more likely a mistake in the plans or formulas
            solver.add(formulas.not(actual.fails()), formulas.or(expected.present()));
            return switch (solver.check()) {
                case SATISFIABLE -> new Verdict(EQUIVALENT, tableRows, elapsed(start), Optional.empty());
                case UNKNOWN -> new Verdict(UNKNOWN, tableRows, elapsed(start), Optional.empty());
                case UNSATISFIABLE -> new Verdict(UNKNOWN, tableRows, elapsed(start), Optional.of("The plan never returns a row"));
            };
        }
    }

    private static Duration elapsed(long start)
    {
        return Duration.ofNanos(System.nanoTime() - start);
    }

    /**
     * Returns whether there is any row that one relation has more often than the other one
     */
    private static BoolExpr differs(Formulas formulas, SymbolicRelation left, List<Symbol> leftColumns, SymbolicRelation right, List<Symbol> rightColumns)
    {
        checkArgument(leftColumns.size() == rightColumns.size(), "plans have different columns: %s and %s", leftColumns, rightColumns);
        List<SymbolicValue> row = leftColumns.stream()
                .map(column -> new SymbolicValue(formulas.any("row", column.type()), formulas.anyBoolean("row"), formulas.constant(false)))
                .collect(toImmutableList());
        return formulas.not(formulas.equal(
                formulas.count(occurrences(formulas, row, left, leftColumns)),
                formulas.count(occurrences(formulas, row, right, rightColumns))));
    }

    private static List<BoolExpr> occurrences(Formulas formulas, List<SymbolicValue> row, SymbolicRelation relation, List<Symbol> columns)
    {
        List<BoolExpr> occurrences = new ArrayList<>();
        for (Row other : relation.rows()) {
            List<BoolExpr> same = new ArrayList<>();
            same.add(other.present());
            for (int i = 0; i < row.size(); i++) {
                same.add(row.get(i).isIdentical(other.get(columns.get(i)), formulas));
            }
            occurrences.add(formulas.and(same));
        }
        return occurrences;
    }

    private static String describe(Model model, PlanEncoder encoder, SymbolicRelation expected, PlanNode original, SymbolicRelation actual, PlanNode replacement)
    {
        StringBuilder result = new StringBuilder();
        encoder.tables().forEach((name, table) -> result.append("%s %s%n".formatted(name, describe(model, table))));
        result.append("original plan: %s%n".formatted(describe(model, expected, original.getOutputSymbols())));
        result.append("new plan: %s".formatted(describe(model, actual, replacement.getOutputSymbols())));
        return result.toString();
    }

    private static String describe(Model model, SymbolicTable table)
    {
        return table.columns().keySet() + ": " + IntStream.range(0, table.present().size())
                .filter(row -> isTrue(model, table.present().get(row)))
                .mapToObj(row -> table.columns().values().stream()
                        .map(column -> value(model, column.get(row)))
                        .collect(joining(", ", "(", ")")))
                .collect(joining(", "));
    }

    private static String describe(Model model, SymbolicRelation relation, List<Symbol> columns)
    {
        if (isTrue(model, relation.fails())) {
            return "fails";
        }
        List<String> rows = relation.rows().stream()
                .filter(row -> isTrue(model, row.present()))
                .map(row -> columns.stream()
                        .map(column -> value(model, row.get(column)))
                        .collect(joining(", ", "(", ")")))
                .collect(toImmutableList());
        return rows.isEmpty() ? "no rows" : String.join(", ", rows);
    }

    private static String value(Model model, SymbolicValue value)
    {
        if (isTrue(model, value.isNull())) {
            return "NULL";
        }
        return switch (model.eval(value.value(), true)) {
            // The numbers are signed
            case BitVecNum number -> Integer.toString((number.getInt() << (Integer.SIZE - number.getSortSize())) >> (Integer.SIZE - number.getSortSize()));
            case Expr<?> other -> other.toString();
        };
    }

    private static boolean isTrue(Model model, BoolExpr formula)
    {
        return model.eval(formula, true).isTrue();
    }
}
