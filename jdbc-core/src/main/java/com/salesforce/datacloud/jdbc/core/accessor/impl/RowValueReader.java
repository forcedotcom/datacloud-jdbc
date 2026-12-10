/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core.accessor.impl;

import com.salesforce.datacloud.jdbc.core.accessor.QueryJDBCAccessor;
import com.salesforce.datacloud.jdbc.core.accessor.QueryJDBCAccessorFactory;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.Types;

/**
 * Copies one Arrow struct into a {@link DataCloudStruct}.
 *
 * <p>Struct cells are not read with {@link StructVector#getObject(int)}. That method drops null
 * children, and with {@code arrow.enable_null_check_for_get=false} a null utf8 child comes back as
 * stale {@code Text}. Child accessors are built once per vector and reused across rows.
 */
final class RowValueReader {

    private RowValueReader() {
        throw new UnsupportedOperationException("This is a utility class and cannot be instantiated");
    }

    /** One accessor set for a struct vector. Safe for sequential reads of that vector. */
    static Binding bind(StructVector vector, ZoneId sessionZone) throws SQLException {
        return new Binding(vector, sessionZone);
    }

    static final class Binding {
        private final List<String> names;
        private final Cell[] cells;
        private int row;

        private Binding(StructVector vector, ZoneId sessionZone) throws SQLException {
            List<FieldVector> children = vector.getChildrenFromFields();
            List<String> childNames = new ArrayList<>(children.size());
            Cell[] childCells = new Cell[children.size()];
            for (int i = 0; i < children.size(); i++) {
                FieldVector child = children.get(i);
                childNames.add(child.getName() == null ? "" : child.getName());
                childCells[i] = cellFor(child, sessionZone);
            }
            this.names = Collections.unmodifiableList(childNames);
            this.cells = childCells;
        }

        /** Read a non-null struct. The caller has already tested the struct validity bit. */
        DataCloudStruct read(int index) throws SQLException {
            this.row = index;
            Object[] values = new Object[cells.length];
            for (int i = 0; i < cells.length; i++) {
                values[i] = cells[i].read();
            }
            return new DataCloudStruct(names, values);
        }

        private Cell cellFor(FieldVector child, ZoneId sessionZone) throws SQLException {
            Types.MinorType minorType = Types.getMinorTypeForArrowType(child.getField().getType());
            if (minorType == Types.MinorType.STRUCT) {
                Binding nested = new Binding((StructVector) child, sessionZone);
                return () -> child.isNull(row) ? null : nested.read(row);
            }
            QueryJDBCAccessor accessor =
                    QueryJDBCAccessorFactory.createAccessor(child, () -> row, sessionZone);
            if (minorType == Types.MinorType.LIST || minorType == Types.MinorType.LARGELIST) {
                // getObject() on a list returns Arrow's List and then StructVector.getObject.
                return () -> child.isNull(row) ? null : accessor.getArray();
            }
            return () -> child.isNull(row) ? null : accessor.getObject();
        }
    }

    @FunctionalInterface
    private interface Cell {
        Object read() throws SQLException;
    }
}
