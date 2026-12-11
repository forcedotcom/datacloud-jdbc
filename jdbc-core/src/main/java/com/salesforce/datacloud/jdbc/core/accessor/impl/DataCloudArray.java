/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core.accessor.impl;

import com.salesforce.datacloud.jdbc.core.accessor.QueryJDBCAccessor;
import com.salesforce.datacloud.jdbc.core.accessor.QueryJDBCAccessorFactory;
import com.salesforce.datacloud.jdbc.core.types.HyperTypes;
import com.salesforce.datacloud.jdbc.protocol.data.ArrowToHyperTypeMapper;
import com.salesforce.datacloud.jdbc.protocol.data.HyperType;
import com.salesforce.datacloud.jdbc.util.SqlErrorCodes;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.Map;
import org.apache.arrow.memory.util.LargeMemoryUtil;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;

public class DataCloudArray implements Array {

    private final Object[] data;
    private final String baseTypeName;
    private final int baseType;
    protected static final String NOT_SUPPORTED_IN_DATACLOUD_QUERY =
            "Array method is not supported in Data Cloud query";

    public DataCloudArray(FieldVector dataVector, long startOffset, long valuesCount) {
        this(dataVector, startOffset, valuesCount, ZoneId.systemDefault());
    }

    public DataCloudArray(FieldVector dataVector, long startOffset, long valuesCount, ZoneId sessionZone) {
        // Extract data immediately during construction (following PostgreSQL JDBC pattern)
        // This makes the object self-contained and independent of ValueVector lifecycle
        this.data = extractDataFromVector(dataVector, startOffset, valuesCount, sessionZone);
        HyperType elementType = ArrowToHyperTypeMapper.toHyperType(dataVector.getField());
        this.baseTypeName = HyperTypes.toJdbcTypeName(elementType);
        this.baseType = HyperTypes.toJdbcTypeCode(elementType);
    }

    /**
     * Extracts data from ValueVector immediately to avoid lifecycle dependencies.
     * This follows the same pattern as PostgreSQL JDBC: extract data during construction.
     */
    private Object[] extractDataFromVector(
            FieldVector dataVector, long startOffset, long valuesCount, ZoneId sessionZone) {
        // Handle empty array case
        if (valuesCount <= 0) {
            return new Object[0];
        }

        // Validate bounds against actual vector size
        if (startOffset < 0 || startOffset >= dataVector.getValueCount()) {
            throw new ArrayIndexOutOfBoundsException(
                    "Start offset " + startOffset + " is out of bounds for vector size " + dataVector.getValueCount());
        }

        long endOffset = startOffset + valuesCount;
        if (endOffset > dataVector.getValueCount()) {
            throw new ArrayIndexOutOfBoundsException(
                    "End offset " + endOffset + " exceeds vector size " + dataVector.getValueCount());
        }

        // Extract data into a new array. For VarChar/VarBinary/FixedSizeBinary/TimeStamp inner
        // types, FieldVector.getObject(int) is gated by arrow.enable_null_check_for_get and
        // returns stale buffer bytes for null rows when the flag is off (set by Iceberg). Check
        // validity explicitly via isNull(int), which is not flag-gated.
        Object[] result = new Object[LargeMemoryUtil.checkedCastToInt(valuesCount)];
        if (dataVector instanceof StructVector) {
            // One binding for every element. StructVector.getObject drops null fields.
            fillComposite(result, dataVector, startOffset, valuesCount, sessionZone, true);
        } else if (dataVector instanceof ListVector || dataVector instanceof LargeListVector) {
            // A nested list must not use getObject: that walks into StructVector.getObject.
            fillComposite(result, dataVector, startOffset, valuesCount, sessionZone, false);
        } else {
            for (int i = 0; i < valuesCount; i++) {
                int absIndex = LargeMemoryUtil.checkedCastToInt(startOffset + i);
                result[i] = dataVector.isNull(absIndex) ? null : dataVector.getObject(absIndex);
            }
        }
        return result;
    }

    /**
     * The constructor stays free of checked exceptions so existing array tests can build it inside
     * lambdas. A failure here is a driver bug.
     */
    private static void fillComposite(
            Object[] result,
            FieldVector dataVector,
            long startOffset,
            long valuesCount,
            ZoneId sessionZone,
            boolean structElements) {
        try {
            RowValueReader.Binding structBinding =
                    structElements ? RowValueReader.bind((StructVector) dataVector, sessionZone) : null;
            IndexCursor cursor = new IndexCursor();
            QueryJDBCAccessor listAccessor = structElements
                    ? null
                    : QueryJDBCAccessorFactory.createAccessor(dataVector, () -> cursor.index, sessionZone);
            for (int i = 0; i < valuesCount; i++) {
                int absIndex = LargeMemoryUtil.checkedCastToInt(startOffset + i);
                if (dataVector.isNull(absIndex)) {
                    result[i] = null;
                    continue;
                }
                if (structElements) {
                    result[i] = structBinding.read(absIndex);
                } else {
                    cursor.index = absIndex;
                    result[i] = listAccessor.getArray();
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("Failed to read composite array element", ex);
        }
    }

    private static final class IndexCursor {
        private int index;
    }

    @Override
    public String getBaseTypeName() {
        return this.baseTypeName;
    }

    @Override
    public int getBaseType() {
        return this.baseType;
    }

    @Override
    public Object getArray() throws SQLException {
        return getArray(null);
    }

    @Override
    public Object getArray(Map<String, Class<?>> map) throws SQLException {
        if (map != null) {
            throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
        }
        return this.data;
    }

    @Override
    public Object getArray(long index, int count) throws SQLException {
        return getArray(index, count, null);
    }

    @Override
    public Object getArray(long index, int count, Map<String, Class<?>> map) throws SQLException {
        if (map != null) {
            throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
        }
        checkBoundaries(index, count);
        int startIndex = (int) index - 1;
        Object[] result = new Object[count];
        System.arraycopy(this.data, startIndex, result, 0, count);
        return result;
    }

    @Override
    public ResultSet getResultSet() throws SQLException {
        throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public ResultSet getResultSet(Map<String, Class<?>> map) throws SQLException {
        throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public ResultSet getResultSet(long index, int count) throws SQLException {
        throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public ResultSet getResultSet(long index, int count, Map<String, Class<?>> map) throws SQLException {
        throw new SQLException(NOT_SUPPORTED_IN_DATACLOUD_QUERY, SqlErrorCodes.FEATURE_NOT_SUPPORTED);
    }

    @Override
    public void free() {
        // no-op
    }

    private void checkBoundaries(long index, int count) {
        // JDBC arrays use 1-based indexing: valid range is 1 <= index <= array.length
        // Special case: getArray(1, 0) on empty array is valid (returns empty array)

        long dataIndex = index - 1; // Convert to 0-based for internal logic

        // Validate JDBC index bounds
        if (dataIndex < 0) {
            throw new ArrayIndexOutOfBoundsException(
                    "Index " + index + " is invalid (JDBC arrays use 1-based indexing)");
        }
        if (dataIndex > this.data.length) {
            throw new ArrayIndexOutOfBoundsException("Index " + index + " is out of bounds for array size "
                    + this.data.length + " (JDBC arrays use 1-based indexing)");
        }

        // Validate count bounds (only check when count > 0)
        if (count > 0 && (dataIndex + count) > this.data.length) {
            throw new ArrayIndexOutOfBoundsException("Index " + index + " + count " + count + " exceeds array size "
                    + this.data.length + " (JDBC arrays use 1-based indexing)");
        }
    }
}
