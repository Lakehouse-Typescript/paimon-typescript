import org.apache.paimon.data.*;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.*;
import org.apache.paimon.table.*;
import org.apache.paimon.types.*;

public class Interop {
    static BinaryString str(String value) {
        return value == null ? null : BinaryString.fromString(value);
    }

    static long nanos(Timestamp value) {
        return value.getMillisecond() * 1000000L + value.getNanoOfMillisecond();
    }

    static void write(Table table, GenericRow... rows) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var write = builder.newWrite(); var commit = builder.newCommit()) {
            for (var row : rows) write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    static SchemaManager schemaManager(LocalFileIO io, Path path) throws Exception {
        String name = "org.apache.paimon.schema." + (SchemaManager.class.isInterface()
                ? "FileSystemSchemaManager" : "SchemaManager");
        return (SchemaManager) Class.forName(name)
                .getConstructor(org.apache.paimon.fs.FileIO.class, Path.class).newInstance(io, path);
    }

    public static void main(String[] args) throws Exception {
        var path = new Path(args[1]);
        var io = LocalFileIO.create();
        boolean keyed = args[2].equals("keyed");
        if (args[0].equals("create")) {
            var builder = Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("region", DataTypes.STRING())
                    .column("label", DataTypes.STRING())
                    .column("amount", DataTypes.BIGINT())
                    .partitionKeys("region")
                    .option("file.format", args[3]);
            if (keyed) builder.primaryKey("region", "id").option("bucket", "3");
            if (args.length > 4) builder.option("data-file.thin-mode", "true");
            schemaManager(io, path).createTable(builder.build());
        }
        if (args[0].equals("defaults")) {
            schemaManager(io, path).commitChanges(
                    SchemaChange.addColumn("amount", DataTypes.BIGINT()),
                    SchemaChange.updateColumnDefaultValue(new String[]{"label"}, "'java'"),
                    SchemaChange.updateColumnDefaultValue(new String[]{"amount"}, "9007199254740993"));
        }
        if (args[0].equals("decimal-defaults")) {
            schemaManager(io, path).commitChanges(
                    SchemaChange.updateColumnDefaultValue(new String[]{"amount"}, "1234"),
                    SchemaChange.updateColumnDefaultValue(new String[]{"rounded"}, "-999.995"),
                    SchemaChange.updateColumnDefaultValue(new String[]{"boundary"}, "999.994"));
        }
        if (args[0].equals("widen-time")) {
            schemaManager(io, path).commitChanges(
                    SchemaChange.updateColumnType("event", DataTypes.TIMESTAMP(9)),
                    SchemaChange.updateColumnType(new String[]{"details", "original"}, DataTypes.TIMESTAMP(9), false),
                    SchemaChange.renameColumn(new String[]{"details", "original"}, "renamed"));
        }
        var table = FileStoreTableFactory.create(io, path);
        if (args[0].equals("read-boundaries")) {
            var read = table.newReadBuilder();
            try (var rows = read.newRead().createReader(read.newScan().plan())) {
                rows.forEachRemaining(row -> System.out.println("ROW " + nanos(row.getTimestamp(0, 7)) + "|" +
                        nanos(row.getTimestamp(1, 8)) + "|" + nanos(row.getTimestamp(2, 9))));
            }
            return;
        }
        if (args[0].equals("widen-time") || args[0].equals("read-time")) {
            if (args[0].equals("widen-time")) {
                write(table, GenericRow.of(2, Timestamp.fromEpochMillis(2022, 123456),
                        GenericRow.of(Timestamp.fromEpochMillis(-2022, 987654), str("java"))));
            }
            var read = table.newReadBuilder();
            try (var rows = read.newRead().createReader(read.newScan().plan())) {
                rows.forEachRemaining(row -> System.out.println("ROW " + row.getInt(0) + "|" +
                        nanos(row.getTimestamp(1, 9)) + "|" + nanos(row.getRow(2, 2).getTimestamp(0, 9))));
            }
            return;
        }
        if (args[0].equals("decimal-defaults") || args[0].equals("read-decimals")) {
            if (args[0].equals("decimal-defaults")) write(table, GenericRow.of(1, null, null, null));
            var decimals = table.newReadBuilder();
            try (var rows = decimals.newRead().createReader(decimals.newScan().plan())) {
                rows.forEachRemaining(row -> System.out.println("ROW " + row.getInt(0) + "|" +
                        (row.isNullAt(1) ? null : row.getDecimal(1, 5, 2)) + "|" +
                        (row.isNullAt(2) ? null : row.getDecimal(2, 5, 2)) + "|" +
                        (row.isNullAt(3) ? null : row.getDecimal(3, 5, 2))));
            }
            return;
        }
        if (args[0].equals("defaults")) {
            write(table, GenericRow.of(2, str("eu"), null, null));
        }
        if (args[0].equals("tag")) {
            table.createTag("native", 1L);
        }
        if (args[0].equals("create")) {
            write(table, GenericRow.of(1, str("eu"), str("first"), 12L),
                         GenericRow.of(2, str("eu"), str("other"), 20L),
                         GenericRow.of(3, str("東京/abc"), null, 35L));
            if (keyed) {
                write(table, GenericRow.of(1, str("eu"), str("revised"), 16L),
                        GenericRow.ofKind(RowKind.DELETE, 2, str("eu"), str("other"), 20L));
            } else {
                write(table, GenericRow.of(4, null, str("more"), null));
            }
        }
        if (args[0].equals("append")) {
            write(table, GenericRow.of(1, str("eu"), str("java"), 99L));
        }
        if (args[0].equals("floats")) {
            write(table, GenericRow.of(0, str("a"), 0.0f, -0.0d),
                    GenericRow.of(1, str("a"), -0.0f, 0.0d),
                    GenericRow.of(2, str("東京/abc"), 123.456f, 456.789d),
                    GenericRow.of(3, null, 23.56f, 42.75d),
                    GenericRow.of(4, str("a"), Float.NaN, 0.0d),
                    GenericRow.of(5, str("a"), 0.0f, Double.NaN),
                    GenericRow.of(6, str("a"), 0.0f, 0.0d));
            return;
        }
        if (args[0].equals("types")) {
            write(table, GenericRow.of(2, Decimal.fromUnscaledLong(12345, 12, 2),
                    Decimal.fromBigDecimal(new java.math.BigDecimal("-12345678901234567890.12"), 30, 2),
                    Timestamp.fromMicros(1234567), -1, new byte[] {1, 2},
                    GenericRow.of(str("java")), new GenericArray(new Integer[] {7, null})));
            var typed = table.newReadBuilder();
            try (var rows = typed.newRead().createReader(typed.newScan().plan())) {
                rows.forEachRemaining(row -> System.out.println("ROW " + row.getInt(0) + "|" +
                        row.getDecimal(1, 12, 2) + "|" + row.getDecimal(2, 30, 2) + "|" +
                        row.getTimestamp(3, 6).toMicros() + "|" + row.getInt(4) + "|" +
                        java.util.Arrays.toString(row.getBinary(5)) + "|" + row.getRow(6, 1).getString(0) +
                        "|" + row.getArray(7).getInt(0) + "|" + row.getArray(7).isNullAt(1)));
            }
            return;
        }
        var reader = table.newReadBuilder();
        try (var rows = reader.newRead().createReader(reader.newScan().plan())) {
            rows.forEachRemaining(row -> System.out.println("ROW " + row.getInt(0) + "|" +
                    (row.isNullAt(1) ? null : row.getString(1)) + "|" +
                    (row.isNullAt(2) ? null : row.getString(2)) + "|" +
                    (row.isNullAt(3) ? null : row.getLong(3))));
        }
    }
}
