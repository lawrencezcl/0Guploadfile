package main

import (
	"os"
	"io"
	"fmt"
	"context"
	"path/filepath"
	"math"

	"github.com/0glabs/0g-storage-client/core"
	"github.com/0glabs/0g-storage-client/indexer"
	"github.com/0glabs/0g-storage-client/transfer"
)

const (
	sourceFile   = "4GB_file.bin"   // 源 4GB 文件路径
	shardSize    = 400 * 1024 * 1024 // 400MB 分片大小
	shardDir     = "shards"         // 分片存储目录
	privateKey   = "你的钱包私钥"
	blockchainRPC = "https://rpc-testnet.0g.ai/"
	indexerRPC   = "https://indexer-testnet.0g.ai/"
)

// 分割大文件
func splitFile() error {
	os.MkdirAll(shardDir, 0755)
	src, err := os.Open(sourceFile)
	if err != nil {
		return err
	}
	defer src.Close()

	fileInfo, _ := src.Stat()
	fileSize := fileInfo.Size()
	numShards := int(math.Ceil(float64(fileSize) / float64(shardSize)))

	for i := 0; i < numShards; i++ {
		shardPath := filepath.Join(shardDir, fmt.Sprintf("shard_%d.bin", i))
		dst, err := os.Create(shardPath)
		if err != nil {
			return err
		}

		_, err = io.CopyN(dst, src, shardSize)
		dst.Close()
		if err != nil && err != io.EOF {
			return err
		}
	}
	fmt.Printf("已分割为 %d 个 400MB 分片\n", numShards)
	return nil
}

// 上传所有分片
func uploadShards() ([]string, error) {
	ctx := context.Background()
	idxClient, err := indexer.NewClient(indexerRPC)
	if err != nil {
		return nil, err
	}

	storageClient, err := core.NewStorageClient(ctx, privateKey, blockchainRPC, idxClient)
	if err != nil {
		return nil, err
	}

	// 设置 fragment size 为 400MB
	uploadOpts := transfer.UploadOptions{
		FragmentSize: shardSize,
	}

	var txHashes []string
	shards, _ := filepath.Glob(filepath.Join(shardDir, "shard_*.bin"))
	for _, shard := range shards {
		txHash, rootHash, err := transfer.UploadFileWithOptions(ctx, storageClient, shard, uploadOpts)
		if err != nil {
			return nil, err
		}
		txHashes = append(txHashes, txHash)
		fmt.Printf("分片 %s 上传完成：txHash=%s, rootHash=%s\n", shard, txHash, rootHash)
	}
	return txHashes, nil
}

// 下载并合并分片
func downloadAndMerge(txHashes []string) error {
	ctx := context.Background()
	idxClient, err := indexer.NewClient(indexerRPC)
	if err != nil {
		return err
	}

	storageClient, err := core.NewStorageClient(ctx, privateKey, blockchainRPC, idxClient)
	if err != nil {
		return err
	}

	mergedFile, err := os.Create("merged_4GB_file.bin")
	if err != nil {
		return err
	}
	defer mergedFile.Close()

	for _, txHash := range txHashes {
		// 通过 txHash 获取文件内容
		fileData, err := transfer.DownloadFileByTxHash(ctx, storageClient, txHash)
		if err != nil {
			return err
		}
		mergedFile.Write(fileData)
	}
	fmt.Println("分片已合并为 merged_4GB_file.bin")
	return nil
}

func main() {
	// 1. 分割文件
	if err := splitFile(); err != nil {
		fmt.Printf("分割失败：%v\n", err)
		return
	}

	// 2. 上传分片
	txHashes, err := uploadShards()
	if err != nil {
		fmt.Printf("上传失败：%v\n", err)
		return
	}

	// 3. 下载并合并
	if err := downloadAndMerge(txHashes); err != nil {
		fmt.Printf("下载合并失败：%v\n", err)
		return
	}
	fmt.Println("所有操作完成！")
}
