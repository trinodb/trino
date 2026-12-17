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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.InputReferenceCompiler.InputReferenceNode;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;

import java.util.ArrayList;
import java.util.List;

import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.trino.sql.gen.InputReferenceCompiler.generateInputReference;
import static java.util.Objects.requireNonNull;

public class DereferenceCodeGenerator
        implements BytecodeGenerator
{
    private final Type returnType;
    private final Expression root;
    private final List<Integer> fields;
    private final TypeOperators typeOperators;

    public DereferenceCodeGenerator(FieldReference fieldReference, TypeOperators typeOperators)
    {
        requireNonNull(fieldReference, "fieldReference is null");
        this.returnType = fieldReference.type();
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");

        List<Integer> reversedFields = new ArrayList<>();
        Expression base = fieldReference;
        while (base instanceof FieldReference ref) {
            reversedFields.add(ref.field());
            base = ref.base();
        }
        this.root = base;
        this.fields = ImmutableList.copyOf(reversedFields.reversed());
    }

    @Override
    public BytecodeNode generateExpression(BytecodeGeneratorContext generator)
    {
        BytecodeNode rootNode = generator.generate(root);
        if (rootNode instanceof InputReferenceNode inputReferenceNode) {
            return inputReferenceNode.dereference(returnType, fields);
        }

        CallSiteBinder callSiteBinder = generator.getCallSiteBinder();
        Scope scope = generator.getScope();

        BytecodeBlock block = new BytecodeBlock().comment("DEREFERENCE").setDescription("DEREFERENCE");
        Variable wasNull = generator.wasNull();
        Variable row = scope.getOrCreateTempVariable(SqlRow.class);

        // clear the wasNull flag before evaluating the row value
        block.putVariable(wasNull, false);
        block.append(rootNode).putVariable(row);

        IfStatement ifRowBlockIsNull = new IfStatement("if row block is null...")
                .condition(wasNull);

        Class<?> javaType = callSiteBinder.getAccessibleType(returnType.getJavaType());
        ifRowBlockIsNull.ifTrue()
                .comment("if row block is null, push null to the stack")
                .putVariable(wasNull, true)
                .pushJavaDefault(javaType);

        ifRowBlockIsNull.ifFalse(generateInputReference(
                typeOperators,
                callSiteBinder,
                scope,
                returnType,
                row.invoke("getRawFieldBlock", Block.class, constantInt(fields.getFirst())),
                row.invoke("getRawIndex", int.class),
                fields.subList(1, fields.size())));

        scope.releaseTempVariableForReuse(row);

        return block.append(ifRowBlockIsNull);
    }
}
