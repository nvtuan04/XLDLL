import java.io.IOException;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class InvertedIndexMapper extends Mapper<Object, Text, Text, Text> {

    private Text word = new Text();
    private Text docID = new Text();

    @Override
    public void map(Object key, Text value, Context context) //Đọc từng dòng + lấy tên file làm docID → phát ra
            throws IOException, InterruptedException {

        // Lấy tên file đang xử lý làm docID
        FileSplit fileSplit = (FileSplit) context.getInputSplit();
        String fileName = fileSplit.getPath().getName();
        docID.set(fileName);

        // Tách từng từ trong dòng
        String[] words = value.toString().toLowerCase()
                              .replaceAll("[^a-zA-Z0-9\\s]", "")
                              .split("\\s+");

        for (String w : words) {
            if (!w.isEmpty()) {
                word.set(w);
                context.write(word, docID); // phát ra (word, docID)
            }
        }
    }
}