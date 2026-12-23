/**
 * This file is part of https://github.com/forcedotcom/datacloud-jdbc which is released under the
 * Apache 2.0 license. See https://github.com/forcedotcom/datacloud-jdbc/blob/main/LICENSE.txt
 */
package com.salesforce.datacloud.jdbc.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.datacloud.jdbc.core.accessor.impl.DataCloudArray;
import com.salesforce.datacloud.jdbc.core.accessor.impl.DataCloudStruct;
import com.salesforce.datacloud.jdbc.core.accessor.impl.StructVectorAccessor;
import com.salesforce.datacloud.jdbc.protocol.QueryResultArrowStream;
import com.salesforce.datacloud.jdbc.util.RootAllocatorTestExtension;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Struct;
import java.sql.Types;
import java.time.ZoneId;
import java.util.Collections;
import lombok.SneakyThrows;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * In-memory Arrow IPC coverage for ROW / struct columns. The published Hyper binary cannot emit a
 * struct, so these tests build the stream the same way {@link DataCloudResultSetMethodTest} does.
 */
class DataCloudStructResultSetTest {

    @RegisterExtension
    static RootAllocatorTestExtension ext = new RootAllocatorTestExtension();

    @Test
    void capturedRowIsReadableAfterClose() throws Exception {
        StructVector struct = struct("r", false);
        IntVector f1 = intChild(struct, "f1", false);
        VarCharVector f2 = utf8Child(struct, "f2", false);
        f1.allocateNew();
        f2.allocateNew();
        struct.allocateNew();
        f1.setSafe(0, 1);
        f2.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
        struct.setIndexDefined(0);
        finish(struct, f1, f2);

        try (DataCloudResultSet rs = open(struct)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getMetaData().getColumnType(1)).isEqualTo(Types.STRUCT);
            assertThat(rs.getMetaData().getColumnTypeName(1)).isEqualTo("ROW");
            assertThat(rs.getMetaData().getColumnClassName(1)).isEqualTo("java.sql.Struct");
            assertThat(rs.getMetaData().isNullable(1)).isEqualTo(java.sql.ResultSetMetaData.columnNoNulls);

            DataCloudStruct value = (DataCloudStruct) rs.getObject(1);
            assertThat(rs.getObject(1, Struct.class)).isInstanceOf(DataCloudStruct.class);
            assertThat(rs.getStruct(1)).isInstanceOf(DataCloudStruct.class);
            assertThat(rs.wasNull()).isFalse();
            assertThat(value.getSQLTypeName()).isEqualTo("ROW");
            assertThat(value.getAttributeNames()).containsExactly("f1", "f2");
            assertThat(value.getAttributes()).containsExactly(1, "a");
            assertThat(value.getAttributes(null)).containsExactly(1, "a");
            assertThat(value.getAttributes(Collections.emptyMap())).containsExactly(1, "a");
            assertThat(value.getAttributes(Collections.singletonMap("OTHER", String.class)))
                    .containsExactly(1, "a");
            assertThatThrownBy(() -> value.getAttributes(Collections.singletonMap("ROW", String.class)))
                    .isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThat(((DataCloudStruct) rs.getObject(1, Collections.emptyMap())).getAttributes())
                    .containsExactly(1, "a");
            assertThat(((DataCloudStruct) rs.getObject(1, Collections.singletonMap("OTHER", String.class)))
                            .getAttributes())
                    .containsExactly(1, "a");
            assertThatThrownBy(() -> rs.getObject(1, Collections.singletonMap("ROW", String.class)))
                    .isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThatThrownBy(() -> rs.getString(1)).isInstanceOf(SQLFeatureNotSupportedException.class);
            assertThatThrownBy(() -> rs.getInt(1)).isInstanceOf(SQLFeatureNotSupportedException.class);

            rs.close();
            assertThat(value.getAttributeNames()).containsExactly("f1", "f2");
            assertThat(value.getAttributes()).containsExactly(1, "a");
        }
    }

    @Test
    void sqlNullStructIsNullAndNullFieldStaysInPlace() throws Exception {
        StructVector struct = struct("r", true);
        IntVector f1 = intChild(struct, "f1", true);
        VarCharVector f2 = utf8Child(struct, "f2", true);
        f1.allocateNew();
        f2.allocateNew();
        struct.allocateNew();
        struct.setNull(0);
        f1.setNull(1);
        f2.setSafe(1, "a".getBytes(StandardCharsets.UTF_8));
        struct.setIndexDefined(1);
        f1.setValueCount(2);
        f2.setValueCount(2);
        struct.setValueCount(2);

        try (DataCloudResultSet rs = open(struct)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getObject(1)).isNull();
            assertThat(rs.wasNull()).isTrue();

            assertThat(rs.next()).isTrue();
            DataCloudStruct value = (DataCloudStruct) rs.getObject(1);
            assertThat(rs.wasNull()).isFalse();
            assertThat(value.getAttributes()).containsExactly(null, "a");
        }
    }

    @Test
    void nestedStructIsDataCloudStruct() throws Exception {
        StructVector outer = struct("r", true);
        StructVector inner =
                outer.addOrGet("inner", new FieldType(true, new ArrowType.Struct(), null), StructVector.class);
        IntVector n = intChild(inner, "n", true);
        n.allocateNew();
        inner.allocateNew();
        outer.allocateNew();
        n.setSafe(0, 5);
        inner.setNull(0);
        outer.setIndexDefined(0);
        n.setSafe(1, 5);
        inner.setIndexDefined(1);
        outer.setIndexDefined(1);
        n.setValueCount(2);
        inner.setValueCount(2);
        outer.setValueCount(2);

        try (DataCloudResultSet rs = open(outer)) {
            assertThat(rs.next()).isTrue();
            DataCloudStruct nullField = (DataCloudStruct) rs.getObject(1);
            assertThat(rs.wasNull()).isFalse();
            assertThat(nullField.getAttributes()[0]).isNull();

            assertThat(rs.next()).isTrue();
            DataCloudStruct value = (DataCloudStruct) rs.getObject(1);
            assertThat(value.getAttributes()[0]).isInstanceOf(DataCloudStruct.class);
            DataCloudStruct child = (DataCloudStruct) value.getAttributes()[0];
            assertThat(child.getAttributeNames()).containsExactly("n");
            assertThat(child.getAttributes()).containsExactly(5);
        }
    }

    @Test
    void arrayOfStructKeepsNullElement() throws Exception {
        ListVector list = ListVector.empty("items", ext.getRootAllocator());
        StructVector data = (StructVector) list.addOrGetVector(new FieldType(true, new ArrowType.Struct(), null))
                .getVector();
        IntVector b = intChild(data, "b", true);
        b.allocateNew();
        data.allocateNew();
        list.allocateNew();
        list.startNewValue(0);
        b.setSafe(0, 7);
        data.setIndexDefined(0);
        data.setNull(1);
        list.endValue(0, 2);
        b.setValueCount(2);
        data.setValueCount(2);
        list.setValueCount(1);

        try (DataCloudResultSet rs = open(list)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getObject(1, Array.class)).isInstanceOf(DataCloudArray.class);
            assertThat(rs.getObject(1, Object.class)).isInstanceOf(DataCloudArray.class);
            Object[] elements = (Object[]) ((DataCloudArray) rs.getObject(1, Array.class)).getArray();
            assertThat(elements[0]).isInstanceOf(DataCloudStruct.class);
            assertThat(((DataCloudStruct) elements[0]).getAttributes()).containsExactly(7);
            assertThat(elements[1]).isNull();
        }
    }

    @Test
    void arrayOfArrayOfStructCopiesInnerRow() throws Exception {
        ListVector outer = ListVector.empty("items", ext.getRootAllocator());
        ListVector inner = (ListVector) outer.addOrGetVector(new FieldType(true, new ArrowType.List(), null))
                .getVector();
        StructVector data = (StructVector) inner.addOrGetVector(new FieldType(true, new ArrowType.Struct(), null))
                .getVector();
        IntVector b = intChild(data, "b", true);
        b.allocateNew();
        data.allocateNew();
        inner.allocateNew();
        outer.allocateNew();
        outer.startNewValue(0);
        inner.startNewValue(0);
        b.setSafe(0, 9);
        data.setIndexDefined(0);
        inner.endValue(0, 1);
        outer.endValue(0, 1);
        b.setValueCount(1);
        data.setValueCount(1);
        inner.setValueCount(1);
        outer.setValueCount(1);

        try (DataCloudResultSet rs = open(outer)) {
            assertThat(rs.next()).isTrue();
            Object[] outerElements = (Object[]) ((DataCloudArray) rs.getObject(1)).getArray();
            assertThat(outerElements[0]).isInstanceOf(DataCloudArray.class);
            Object[] innerElements = (Object[]) ((DataCloudArray) outerElements[0]).getArray();
            assertThat(innerElements[0]).isInstanceOf(DataCloudStruct.class);
            assertThat(((DataCloudStruct) innerElements[0]).getAttributes()).containsExactly(9);
        }
    }

    @Test
    void structFieldThatIsArrayOfStruct() throws Exception {
        StructVector outer = struct("r", true);
        ListVector items = outer.addOrGet("items", new FieldType(true, new ArrowType.List(), null), ListVector.class);
        StructVector data = (StructVector) items.addOrGetVector(new FieldType(true, new ArrowType.Struct(), null))
                .getVector();
        IntVector b = intChild(data, "b", true);
        b.allocateNew();
        data.allocateNew();
        items.allocateNew();
        outer.allocateNew();
        items.startNewValue(0);
        b.setSafe(0, 3);
        data.setIndexDefined(0);
        items.endValue(0, 1);
        b.setValueCount(1);
        data.setValueCount(1);
        items.setValueCount(1);
        outer.setIndexDefined(0);
        outer.setValueCount(1);

        try (DataCloudResultSet rs = open(outer)) {
            assertThat(rs.next()).isTrue();
            DataCloudStruct value = (DataCloudStruct) rs.getObject(1);
            assertThat(value.getAttributes()[0]).isInstanceOf(DataCloudArray.class);
            Object[] elements = (Object[]) ((DataCloudArray) value.getAttributes()[0]).getArray();
            assertThat(elements[0]).isInstanceOf(DataCloudStruct.class);
            assertThat(((DataCloudStruct) elements[0]).getAttributeNames()).containsExactly("b");
            assertThat(((DataCloudStruct) elements[0]).getAttributes()).containsExactly(3);
        }
    }

    @Test
    void emptyStructHasNoAttributes() throws Exception {
        StructVector struct = struct("r", true);
        struct.allocateNew();
        struct.setIndexDefined(0);
        struct.setValueCount(1);

        try (DataCloudResultSet rs = open(struct)) {
            assertThat(rs.next()).isTrue();
            DataCloudStruct value = (DataCloudStruct) rs.getObject(1);
            assertThat(value.getAttributeNames()).isEmpty();
            assertThat(value.getAttributes()).isEmpty();
        }
    }

    @Test
    void nullLargeListFieldStaysNull() throws Exception {
        StructVector outer = struct("r", true);
        try (StructVector ignored = outer) {
            LargeListVector items = outer.addOrGet(
                    "items", new FieldType(true, new ArrowType.LargeList(), null), LargeListVector.class);
            items.allocateNew();
            outer.allocateNew();
            items.setNull(0);
            outer.setIndexDefined(0);
            items.setValueCount(1);
            outer.setValueCount(1);

            // LargeList is not a column type the result set accepts. The field reader still has to
            // keep a null list slot instead of calling StructVector.getObject.
            StructVectorAccessor accessor = new StructVectorAccessor(outer, () -> 0, ZoneId.systemDefault());
            DataCloudStruct row = (DataCloudStruct) accessor.getObject();
            assertThat(accessor.wasNull()).isFalse();
            assertThat(row.getAttributeNames()).containsExactly("items");
            assertThat(row.getAttributes()).containsExactly((Object) null);
        }
    }

    @Test
    void largeListElementVectorIsReadBeforeItsTypeIsRejected() throws Exception {
        try (LargeListVector inner = LargeListVector.empty("items", ext.getRootAllocator())) {
            StructVector data = (StructVector) inner.addOrGetVector(new FieldType(true, new ArrowType.Struct(), null))
                    .getVector();
            IntVector b = intChild(data, "b", true);
            b.allocateNew();
            data.allocateNew();
            inner.allocateNew();
            inner.startNewValue(0);
            b.setSafe(0, 9);
            data.setIndexDefined(0);
            inner.endValue(0, 1);
            b.setValueCount(1);
            data.setValueCount(1);
            inner.setValueCount(1);

            // The copy runs, then the element type lookup rejects LargeList. Hyper does not emit it.
            assertThatThrownBy(() -> new DataCloudArray(inner, 0, 1, ZoneId.systemDefault()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("LargeList");
        }
    }

    @Test
    void rowValueReaderCannotBeConstructed() throws Exception {
        Constructor<?> constructor = Class.forName("com.salesforce.datacloud.jdbc.core.accessor.impl.RowValueReader")
                .getDeclaredConstructor();
        constructor.setAccessible(true);
        assertThatThrownBy(constructor::newInstance)
                .isInstanceOf(InvocationTargetException.class)
                .hasCauseInstanceOf(UnsupportedOperationException.class);
    }

    private static StructVector struct(String name, boolean nullable) {
        return new StructVector(
                name, ext.getRootAllocator(), new FieldType(nullable, new ArrowType.Struct(), null), null);
    }

    private static IntVector intChild(StructVector parent, String name, boolean nullable) {
        return parent.addOrGet(name, new FieldType(nullable, new ArrowType.Int(32, true), null), IntVector.class);
    }

    private static VarCharVector utf8Child(StructVector parent, String name, boolean nullable) {
        return parent.addOrGet(name, new FieldType(nullable, new ArrowType.Utf8(), null), VarCharVector.class);
    }

    private static void finish(StructVector struct, org.apache.arrow.vector.FieldVector... children) {
        for (org.apache.arrow.vector.FieldVector child : children) {
            child.setValueCount(1);
        }
        struct.setValueCount(1);
    }

    @SneakyThrows
    private static DataCloudResultSet open(org.apache.arrow.vector.FieldVector vector) {
        BufferAllocator writeAllocator = ext.getRootAllocator();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (VectorSchemaRoot root =
                new VectorSchemaRoot(Collections.singletonList(vector.getField()), Collections.singletonList(vector))) {
            root.setRowCount(vector.getValueCount());
            try (ArrowStreamWriter writer = new ArrowStreamWriter(root, null, out)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
        }
        RootAllocator readerAllocator = new RootAllocator(Long.MAX_VALUE);
        ArrowStreamReader reader = new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), readerAllocator);
        return DataCloudResultSet.of(
                new QueryResultArrowStream.Result(reader, readerAllocator), "row-test", ZoneId.systemDefault());
    }
}
