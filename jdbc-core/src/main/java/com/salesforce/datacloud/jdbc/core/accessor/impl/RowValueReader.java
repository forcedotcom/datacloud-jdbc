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
import java.util.List;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.Types;

/**
 * Copies one Arrow cell into a JDBC value.
 *
 * <p>Struct cells are not read with {@link StructVector#getObject(int)}. That method drops null
 * children, and with {@code arrow.enable_null_check_for_get=false} a null utf8 child comes back as
 * stale {@code Text}. Each child is read through {@link QueryJDBCAccessorFactory} after
 * {@link FieldVector#isNull(int)}.
 */
final class RowValueReader {

    private RowValueReader() {
        throw new UnsupportedOperationException("This is a utility class and cannot be instantiated");
    }

    /** Read a non-null struct at {@code index}. The caller has already tested the struct validity bit. */
    static DataCloudStruct readStruct(StructVector vector, int index, ZoneId sessionZone) throws SQLException {
        List<FieldVector> children = vector.getChildrenFromFields();
        List<String> names = new ArrayList<>(children.size());
        Object[] values = new Object[children.size()];
        for (int i = 0; i < children.size(); i++) {
            FieldVector child = children.get(i);
            names.add(child.getName() == null ? "" : child.getName());
            values[i] = readChild(child, index, sessionZone);
        }
        return new DataCloudStruct(names, values);
    }

    private static Object readChild(FieldVector vector, int index, ZoneId sessionZone) throws SQLException {
        if (vector.isNull(index)) {
            return null;
        }
        Types.MinorType minorType = Types.getMinorTypeForArrowType(vector.getField().getType());
        if (minorType == Types.MinorType.STRUCT) {
            return readStruct((StructVector) vector, index, sessionZone);
        }
        final int row = index;
        QueryJDBCAccessor accessor = QueryJDBCAccessorFactory.createAccessor(vector, () -> row, sessionZone);
        if (minorType == Types.MinorType.LIST || minorType == Types.MinorType.LARGELIST) {
            // getObject() on a list accessor returns Arrow's List, which calls StructVector.getObject
            // for a struct element. getArray() copies through DataCloudArray.
            return accessor.getArray();
        }
        return accessor.getObject();
    }
}
