/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core.accessor.impl;

import com.salesforce.datacloud.jdbc.core.accessor.QueryJDBCAccessor;
import com.salesforce.datacloud.jdbc.util.SqlErrorCodes;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Struct;
import java.time.ZoneId;
import java.util.Map;
import java.util.function.IntSupplier;
import org.apache.arrow.vector.complex.StructVector;

/** Reads one Arrow struct column as a {@link DataCloudStruct}. */
public class StructVectorAccessor extends QueryJDBCAccessor {

    private final StructVector vector;
    private final RowValueReader.Binding binding;

    public StructVectorAccessor(StructVector vector, IntSupplier currentRowSupplier, ZoneId sessionZone)
            throws SQLException {
        super(currentRowSupplier);
        this.vector = vector;
        this.binding = RowValueReader.bind(vector, sessionZone);
    }

    @Override
    public Class<?> getObjectClass() {
        return Struct.class;
    }

    @Override
    public Object getObject() throws SQLException {
        return readCurrent();
    }

    @Override
    public Struct getStruct() throws SQLException {
        return (Struct) readCurrent();
    }

    @Override
    public Object getObject(Map<String, Class<?>> map) throws SQLException {
        if (map != null && map.containsKey(DataCloudStruct.SQL_TYPE_NAME)) {
            throw new SQLFeatureNotSupportedException(
                    "Custom type maps are not supported", SqlErrorCodes.FEATURE_NOT_SUPPORTED);
        }
        return getObject();
    }

    private Object readCurrent() throws SQLException {
        int row = getCurrentRow();
        // The struct validity bit, not a child. A valid row of null fields is not SQL NULL.
        this.wasNull = vector.isNull(row);
        if (this.wasNull) {
            return null;
        }
        return binding.read(row);
    }
}
