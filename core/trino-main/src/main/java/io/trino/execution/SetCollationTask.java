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
package io.trino.execution;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.execution.warnings.WarningCollector;
import io.trino.security.AccessControl;
import io.trino.spi.type.Collation;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.PadAttribute;
import io.trino.sql.tree.SetCollation;

import java.util.List;
import java.util.Optional;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.SystemSessionProperties.SESSION_COLLATION;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.canonicalize;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static java.util.Objects.requireNonNull;

/// Sets or removes the SQL-session collation (ISO/IEC 9075-2 19.10), which is the
/// `session_collation` session property, so a client keeps it as any other session property.
public class SetCollationTask
        implements DataDefinitionTask<SetCollation>
{
    private final AccessControl accessControl;

    @Inject
    public SetCollationTask(AccessControl accessControl)
    {
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
    }

    @Override
    public String getName()
    {
        return "SET COLLATION";
    }

    @Override
    public ListenableFuture<Void> execute(
            SetCollation statement,
            QueryStateMachine stateMachine,
            List<Expression> parameters,
            WarningCollector warningCollector)
    {
        Session session = stateMachine.getSession();
        accessControl.checkCanSetSystemSessionProperty(session.getIdentity(), session.getQueryId(), SESSION_COLLATION);

        if (statement.getCollation().isEmpty()) {
            stateMachine.addResetSessionProperties(SESSION_COLLATION);
            return immediateVoidFuture();
        }

        String name = canonicalize(statement.getCollation().get());
        Collation collation = collationRegistry().findCollation(name)
                .orElseThrow(() -> semanticException(COLLATION_NOT_FOUND, statement.getCollation().get(), "Collation not found: %s", name));
        if (statement.getPadAttribute().equals(Optional.of(PadAttribute.PAD_SPACE))) {
            collation = collation.withPadSpace();
        }
        stateMachine.addSetSessionProperties(SESSION_COLLATION, collation.descriptor());
        return immediateVoidFuture();
    }
}
