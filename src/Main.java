import javafx.application.Application;
import javafx.application.Platform;
import javafx.geometry.Insets;
import javafx.scene.Scene;
import javafx.scene.control.*;
import javafx.scene.layout.*;
import javafx.stage.FileChooser;
import javafx.stage.Stage;

import java.io.File;
import java.util.concurrent.atomic.AtomicLong;

public class Main extends Application {

    private File selectedFile;
    private DownloadManager manager;
    private AtomicLong downloaded = new AtomicLong(0);
    private Button startSeqBtn;
    private Button startParBtn;
    private Button cancelBtn;
    private Slider threadsSlider;
    private Label threadsLabel;

    @Override
    public void start(Stage stage) {

        Label title = new Label("Multi-Threaded File Downloader (Simulator)");
        title.setStyle("-fx-font-size:16px; -fx-font-weight:bold;");

        Label fileLabel = new Label("No file selected");

        ProgressBar progressBar = new ProgressBar(0);
        progressBar.setPrefWidth(480);

        TextArea logArea = new TextArea();
        logArea.setPrefHeight(240);
        logArea.setEditable(false);

        // Thread count slider
        threadsSlider = new Slider(1, 12, 4);
        threadsSlider.setMajorTickUnit(1);
        threadsSlider.setMinorTickCount(0);
        threadsSlider.setSnapToTicks(true);
        threadsSlider.setShowTickMarks(true);
        threadsSlider.setShowTickLabels(true);
        threadsLabel = new Label("Threads: 4");

        threadsSlider.valueProperty().addListener((obs, oldV, newV) -> {
            int v = newV.intValue();
            threadsLabel.setText("Threads: " + v);
        });

        Button chooseFile = new Button("Choose File");
        startSeqBtn = new Button("Run Sequential");
        startParBtn = new Button("Run Parallel");
        cancelBtn = new Button("Cancel");

        startSeqBtn.setDisable(false);
        startParBtn.setDisable(false);
        cancelBtn.setDisable(true);

        chooseFile.setOnAction(e -> {
            FileChooser chooser = new FileChooser();
            selectedFile = chooser.showOpenDialog(stage);
            if (selectedFile != null) {
                fileLabel.setText("Selected: " + selectedFile.getAbsolutePath());
            }
        });

        startSeqBtn.setOnAction(e -> {
            if (selectedFile == null) {
                showAlert("Please choose a file first.");
                return;
            }
            startSeqBtn.setDisable(true);
            startParBtn.setDisable(true);
            cancelBtn.setDisable(false);
            runDownload(false, progressBar, logArea);
        });

        startParBtn.setOnAction(e -> {
            if (selectedFile == null) {
                showAlert("Please choose a file first.");
                return;
            }
            startSeqBtn.setDisable(true);
            startParBtn.setDisable(true);
            cancelBtn.setDisable(false);
            runDownload(true, progressBar, logArea);
        });

        cancelBtn.setOnAction(e -> {
            if (manager != null) {
                manager.cancelAll();
                appendLog(logArea, "Cancellation requested.");
                cancelBtn.setDisable(true);
            }
        });

        HBox controls = new HBox(8, chooseFile, startSeqBtn, startParBtn, cancelBtn);
        controls.setPadding(new Insets(8));

        HBox threadRow = new HBox(8, threadsLabel, threadsSlider);
        threadRow.setPadding(new Insets(4));

        VBox root = new VBox(10,
                title,
                fileLabel,
                threadRow,
                progressBar,
                controls,
                new Label("Logs:"),
                logArea
        );
        root.setPadding(new Insets(12));

        stage.setScene(new Scene(root, 520, 480));
        stage.setTitle("Parallel Downloader Simulator");
        stage.show();
    }

    private void runDownload(boolean parallel, ProgressBar bar, TextArea logArea) {
        downloaded.set(0);
        bar.setProgress(0);
        logArea.clear();

        int threads = (int) threadsSlider.getValue();
        manager = new DownloadManager(threads);

        Thread worker = new Thread(() -> {
            try {
                long fileSize = selectedFile.length();

                long time;
                if (parallel) {
                    time = manager.downloadParallel(
                            selectedFile.getAbsolutePath(),
                            "output_parallel.dat",
                            bytes -> {
                                long tot = downloaded.addAndGet(bytes);
                                updateProgress(bar, tot, fileSize);
                            },
                            msg -> appendLog(logArea, msg)
                    );
                } else {
                    time = manager.downloadSequential(
                            selectedFile.getAbsolutePath(),
                            "output_sequential.dat",
                            bytes -> {
                                long tot = downloaded.addAndGet(bytes);
                                updateProgress(bar, tot, fileSize);
                            },
                            msg -> appendLog(logArea, msg)
                    );
                }

                appendLog(logArea, "Finished in " + time + " ms");

            } catch (Exception ex) {
                appendLog(logArea, "Error: " + ex.getMessage());
                ex.printStackTrace();
            } finally {
                Platform.runLater(() -> {
                    startSeqBtn.setDisable(false);
                    startParBtn.setDisable(false);
                    cancelBtn.setDisable(true);
                });
                if (manager != null) manager.shutdown();
            }
        });
        worker.setDaemon(true);
        worker.start();
    }

    private void updateProgress(ProgressBar bar, long done, long total) {
        Platform.runLater(() -> {
            double p = total == 0 ? 0 : (double) done / total;
            bar.setProgress(Math.min(1.0, p));
        });
    }

    private void appendLog(TextArea area, String msg) {
        Platform.runLater(() -> {
            area.appendText(msg + "\n");
        });
    }

    private void showAlert(String text) {
        Platform.runLater(() -> {
            Alert a = new Alert(Alert.AlertType.INFORMATION, text, ButtonType.OK);
            a.showAndWait();
        });
    }

    public static void main(String[] args) {
        launch();
    }
}
