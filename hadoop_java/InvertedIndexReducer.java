import java.io.IOException;
import java.util.TreeSet;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class InvertedIndexReducer extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) //Nhận (word, [doc1, doc2...]) → loại trùng, sắp xếp → xuất ra word
            throws IOException, InterruptedException {

        // Dùng TreeSet để tự động loại trùng và sắp xếp
        TreeSet<String> docList = new TreeSet<>();

        for (Text val : values) {
            docList.add(val.toString());
        }

        // Gom thành chuỗi: [doc1, doc2, ...]
        StringBuilder sb = new StringBuilder("[");
        for (String doc : docList) {
            sb.append(doc).append(", ");
        }
        // Xóa dấu phẩy cuối
        if (sb.length() > 1) {
            sb.setLength(sb.length() - 2);
        }
        sb.append("]");

        context.write(key, new Text(sb.toString()));
    }
}