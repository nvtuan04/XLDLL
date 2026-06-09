import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class WordCountMapper extends Mapper<Object, Text, Text, IntWritable> {
    private final IntWritable one = new IntWritable(1);
    private Text word = new Text();

    @Override
    public void map(Object key, Text value, Context context) //Đọc từng dòng văn bản → tách từ → phát ra cặp 
            throws IOException, InterruptedException {
        String[] words = value.toString().toLowerCase()
                             .replaceAll("[^a-zA-Z0-9\\s]", "")
                             .split("\\s+");
        for (String w : words) {
            if (!w.isEmpty()) {
                word.set(w);
                context.write(word, one);
            }
        }
    }
}