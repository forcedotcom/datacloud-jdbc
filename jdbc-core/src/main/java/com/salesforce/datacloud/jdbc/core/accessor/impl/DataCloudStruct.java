/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core.accessor.impl;

import com.salesforce.datacloud.jdbc.util.SqlErrorCodes;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Struct;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * A Hyper {@code ROW} value copied off its Arrow struct vector.
 *
 * <p>{@link Struct} carries attributes by position only. Field names are available from
 * {@link #getAttributeNames()} in the same order. The snapshot does not retain Arrow buffers, so
 * it stays readable after the result set is closed.
 */
public class DataCloudStruct implements Struct {

    /** SQL type name returned by {@link #getSQLTypeName()} and used as a JDBC type-map key. */
    public static final String SQL_TYPE_NAME = "ROW";

    private final List<String> attributeNames;
    private final Object[] attributes;

    public DataCloudStruct(List<String> attributeNames, Object[] attributes) {
        this.attributeNames = Collections.unmodifiableList(new ArrayList<>(attributeNames));
        this.attributes = attributes;
    }

    /** Arrow child names, in the same order as {@link #getAttributes()}. */
    public List<String> getAttributeNames() {
        return attributeNames;
    }

    @Override
    public String getSQLTypeName() {
        return SQL_TYPE_NAME;
    }

    @Override
    public Object[] getAttributes() {
        return attributes;
    }

    @Override
    public Object[] getAttributes(Map<String, Class<?>> map) throws SQLException {
        if (map != null && map.containsKey(SQL_TYPE_NAME)) {
            throw new SQLFeatureNotSupportedException(
                    "Custom type maps are not supported", SqlErrorCodes.FEATURE_NOT_SUPPORTED);
        }
        return attributes;
    }
}
