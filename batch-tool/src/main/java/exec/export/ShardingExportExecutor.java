/*
 * Copyright [2013-2021], Alibaba Group Holding Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package exec.export;

import cmd.BaseOperateCommand;
import com.alibaba.druid.pool.DruidDataSource;
import com.lmax.disruptor.EventFactory;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.WorkerPool;
import datasource.DataSourceConfig;
import exception.DatabaseException;
import model.CyclicAtomicInteger;
import model.config.FileFormat;
import model.db.TableFieldMetaInfo;
import model.db.TableTopology;
import model.encrypt.BaseCipher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import util.CountStat;
import util.DbUtil;
import util.FileUtil;
import util.SyncUtil;
import worker.MyThreadPool;
import worker.MyWorkerPool;
import worker.export.CollectFragmentWorker;
import worker.export.DirectExportWorker;
import worker.export.ExportConsumer;
import worker.export.ExportEvent;
import worker.export.ExportProducer;
import worker.factory.ExportWorkerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static model.config.ConfigConstant.APP_NAME;

public class ShardingExportExecutor extends BaseExportExecutor {
    private static final Logger logger = LoggerFactory.getLogger(ShardingExportExecutor.class);

    private final AtomicReference<String> curTableName = new AtomicReference<>(null);

    public ShardingExportExecutor(DataSourceConfig dataSourceConfig,
                                  DruidDataSource druid,
                                  BaseOperateCommand baseCommand) {
        super(dataSourceConfig, druid, baseCommand);
    }

    @Override
    void exportData() {
        List<String> tableNames = command.getTableNames();
        boolean hasFailure = false;
        for (String tableName : tableNames) {
            try {
                handleSingleTable(tableName);
            } catch (Exception e) {
                hasFailure = true;
                logger.error("导出 {} 数据失败：{}", tableName, e.getMessage());
            }
        }
        if (hasFailure) {
            throw new RuntimeException("Export failed, see logs for details");
        }
    }

    /**
     * 处理分库分表导出命令
     */
    private void doExportWithSharding(String tableName) {
        String filePathPrefix = FileUtil.getFilePathPrefix(config.getPath(),
            config.getFilenamePrefix(), tableName);
        List<TableTopology> topologyList = null;
        try (Connection connection = dataSource.getConnection()) {
            topologyList = DbUtil.getTopology(connection, tableName);
        } catch (DatabaseException e) {
            logger.error("Try export with '-sharding false'");
            throw new RuntimeException(e.getMessage());
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        int startOffset = 0;
        if (config.getStartPart() >= 0 && config.getEndPart() >= 0) {
            int startPart = config.getStartPart();
            int endPart = config.getEndPart();
            if (endPart >= topologyList.size()) {
                throw new IllegalArgumentException(
                    String.format("EndPart %d is larger than topology size %d", endPart, topologyList.size()));
            }
            startOffset = startPart;
            // topologyList is in order
            List<TableTopology> newTopologyList = new ArrayList<>(topologyList.subList(startPart, endPart + 1));
            topologyList = newTopologyList;
            logger.info("导出表 {} 分片 {} ~ {}", tableName, startPart, endPart);
        } else {
            logger.info("导出表 {} 所有分片，总分片数：{}", tableName, topologyList.size());
        }

        ExecutorService executor = null;
        try (Connection connection = dataSource.getConnection()) {
            boolean isBroadCast = DbUtil.isBroadCast(connection, tableName);
            if (isBroadCast) {
                TableTopology firstTopology = topologyList.get(0);
                topologyList.clear();
                topologyList.add(firstTopology);
            }
            TableFieldMetaInfo tableFieldMetaInfo = DbUtil.getTableFieldMetaInfo(connection,
                getSchemaName(), tableName, command.getColumnNames());
            // 分片数
            final int shardSize = topologyList.size();
            int parallelism = config.getParallelism();
            parallelism = parallelism > 0 ? parallelism : shardSize;
            Semaphore permitted = new Semaphore(parallelism, true);

            executor = MyThreadPool.createExecutorWithEnsure(APP_NAME, shardSize);
            DirectExportWorker directExportWorker;
            CountDownLatch countDownLatch = SyncUtil.newMainCountDownLatch(shardSize);
            List<Future<?>> pendingFutures = new ArrayList<>();
            switch (config.getExportWay()) {
            case MAX_LINE_NUM_IN_SINGLE_FILE:
            case DEFAULT:
                for (int i = 0; i < shardSize; i++) {
                    int suffix = startOffset + i;
                    directExportWorker = ExportWorkerFactory.buildDefaultDirectExportWorker(dataSource,
                        tableName,
                        topologyList.get(i), tableFieldMetaInfo,
                        filePathPrefix + suffix, config);
                    directExportWorker.setCountDownLatch(countDownLatch);
                    directExportWorker.setPermitted(permitted);
                    pendingFutures.add(executor.submit(directExportWorker));
                }
                try {
                    countDownLatch.await();
                } catch (InterruptedException e) {
                    logger.error("Interrupted when waiting for finish", e);
                }
                // 失败必须传播 不能静默当作导出成功
                for (Future<?> future : pendingFutures) {
                    try {
                        future.get();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } catch (ExecutionException e) {
                        throw new RuntimeException("导出任务失败", e.getCause());
                    }
                }
                break;
            case FIXED_FILE_NUM:
                shardingExportWithFixedFile(tableName, topologyList, tableFieldMetaInfo, shardSize, filePathPrefix,
                    executor, permitted, countDownLatch);
                break;
            default:
                throw new RuntimeException("Unsupported export exception: " + config.getExportWay());
            }
            logger.info("导出 {} 数据完成，导出计数：{}", tableName, CountStat.getDbRowCount());
        } catch (DatabaseException | SQLException e) {
            logger.error(e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            if (executor != null) {
                executor.shutdown();
            }
        }
    }

    private void shardingExportWithFixedFile(String tableName, List<TableTopology> topologyList,
                                             TableFieldMetaInfo tableFieldMetaInfo,
                                             int shardSize,
                                             String filePathPrefix,
                                             ExecutorService executor,
                                             Semaphore permitted,
                                             CountDownLatch countDownLatch) {
        BaseCipher cipher = BaseCipher.getCipher(config.getEncryptionConfig(), true);
        if (cipher != null && !cipher.supportBlock()) {
            throw new UnsupportedOperationException(config.getEncryptionConfig().getEncryptionMode()
                + " does not support export with fixed-number files");
        }
        // 初始化缓冲区等
        EventFactory<ExportEvent> factory = ExportEvent::new;
        RingBuffer<ExportEvent> ringBuffer = MyWorkerPool.createRingBuffer(factory);
        AtomicInteger emittedDataCounter = SyncUtil.newRemainDataCounter();
        // 消费者数量与文件数一致 生产者数量和shard数一致
        final int consumerCount = config.getLimitNum(), producerCount = shardSize;

        ExportConsumer[] consumers = new ExportConsumer[consumerCount];
        String[] filePaths = new String[consumerCount];
        for (int i = 0; i < consumers.length; i++) {
            filePaths[i] = filePathPrefix + i;
            if (config.getFileFormat() != FileFormat.NONE) {
                filePaths[i] += config.getFileFormat().getSuffix();
            }
            consumers[i] = new ExportConsumer(filePaths[i], emittedDataCounter,
                config.isWithHeader(),
                config.getSeparator().getBytes(),
                tableFieldMetaInfo, config.getCompressMode(), config.getCharset());
            consumers[i].setCipher(cipher);
        }
        WorkerPool<ExportEvent> workerPool = MyWorkerPool.createWorkerPool(ringBuffer, consumers);
        workerPool.start(executor);

        ExecutorService producerExecutor = MyThreadPool.createExecutorWithEnsure("producer", producerCount);
        List<Future<?>> producerFutures = new ArrayList<>();
        RuntimeException producerError = null;
        // 每一个生产者最后的碎片数据处理
        if (producerCount >= consumerCount * 2 || consumerCount <= 4) {
            // 当生产者数量略大于消费者时 没必要轮询分配碎片
            for (TableTopology topology : topologyList) {
                ExportProducer producer = new ExportProducer(dataSource, tableName, topology,
                    tableFieldMetaInfo, ringBuffer, config.getSeparator(),
                    countDownLatch, emittedDataCounter, false, config.getQuoteEncloseMode());
                producer.setPermitted(permitted);
                producer.setWhereCondition(config.getWhereCondition());
                producer.putDataMaskerMap(config.getColumnMaskerConfigMap());
                producerFutures.add(producerExecutor.submit(producer));
            }
            waitForFinish(countDownLatch, emittedDataCounter);
            producerError = getProducerError(producerFutures);
            workerPool.drainAndHalt();
        } else {
            Queue<ExportEvent> fragmentQueue = new ArrayBlockingQueue<>(producerCount);
            // 将碎片放入缓冲队列
            for (TableTopology topology : topologyList) {
                ExportProducer producer = new ExportProducer(dataSource, tableName, topology,
                    tableFieldMetaInfo, ringBuffer, config.getSeparator(),
                    countDownLatch, emittedDataCounter,
                    true, config.getQuoteEncloseMode());
                producer.setWhereCondition(config.getWhereCondition());
                producer.putDataMaskerMap(config.getColumnMaskerConfigMap());
                producer.setFragmentQueue(fragmentQueue);
                producer.setPermitted(permitted);
                producerFutures.add(producerExecutor.submit(producer));
            }
            CyclicAtomicInteger cyclicCounter = new CyclicAtomicInteger(consumerCount);
            // 待消费者消费结束
            waitForFinish(countDownLatch, emittedDataCounter);
            producerError = getProducerError(producerFutures);
            workerPool.drainAndHalt();
            CountDownLatch fragmentCountLatch = SyncUtil.newMainCountDownLatch(consumerCount);
            // 再将碎片一次分配给每个文件
            for (int i = 0; i < consumerCount; i++) {
                CollectFragmentWorker collectFragmentWorker = new CollectFragmentWorker(
                    fragmentQueue, filePaths, cyclicCounter, fragmentCountLatch, config.getCompressMode(), config.getCharset());
                executor.submit(collectFragmentWorker);
            }
            try {
                fragmentCountLatch.await();
            } catch (InterruptedException e) {
                logger.error("Interrupted when waiting for finish", e);
            }
        }
        for (ExportConsumer consumer : consumers) {
            consumer.close();
        }
        producerExecutor.shutdown();
        if (producerError != null) {
            throw producerError;
        }
    }

    /**
     * 获取所有生产者任务中的第一个失败 若全部成功返回null
     */
    private RuntimeException getProducerError(List<Future<?>> producerFutures) {
        for (Future<?> future : producerFutures) {
            try {
                future.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new RuntimeException(e);
            } catch (ExecutionException e) {
                return new RuntimeException("导出任务失败", e.getCause());
            }
        }
        return null;
    }

    @Override
    protected void handleSingleTableInner(String tableName) throws Exception {
        this.curTableName.set(tableName);
        doExportWithSharding(tableName);
    }

    @Override
    protected void printStatLog() {
        String tableName = curTableName.get();
        if (tableName != null) {
            logger.info("表 {} 当前导出行数：{}", tableName, CountStat.getTableRowCount(tableName));
        }
    }
}
