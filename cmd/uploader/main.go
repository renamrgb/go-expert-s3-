package main

import (
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
)

var (
	s3Client *s3.S3
	s3Bucket string
	wg       sync.WaitGroup
)

func init() {
	sess, err := session.NewSession(
		&aws.Config{
			Region:           aws.String("us-east-1"),
			Endpoint:         aws.String("http://localhost:4566"),
			S3ForcePathStyle: aws.Bool(true),
			Credentials:      credentials.NewStaticCredentials("test", "test", ""),
			DisableSSL:       aws.Bool(true),
		},
	)
	if err != nil {
		panic(err)
	}

	s3Client = s3.New(sess)
	s3Bucket = "go-expert-example"
}

func main() {
	dir, err := os.Open("./tmp")
	if err != nil {
		panic(err)
	}
	defer dir.Close()
	uploadControll := make(chan struct{}, 100)
	erroFileUpload := make(chan string, 10)

	go func() {
		for {
			select {
			case fileName := <-erroFileUpload:
				<-uploadControll
				wg.Add(1)
				go uploadFile(fileName, uploadControll, erroFileUpload)
			}
		}
	}()
	for {
		files, err := dir.ReadDir(1)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Printf("Error reading directory: %v\n", err)
			continue
		}
		wg.Add(1)
		uploadControll <- struct{}{}
		go uploadFile(files[0].Name(), uploadControll, erroFileUpload)
	}
	wg.Wait()
}

func uploadFile(fileName string, uploadControll <-chan struct{}, erroUploadFile chan<- string) {
	defer wg.Done()
	completeFileName := "./tmp/" + fileName
	fmt.Printf("Uploading file %s to bucket %s\n", completeFileName, s3Bucket)
	f, err := os.Open(completeFileName)
	if err != nil {
		fmt.Printf("Error opening file %s: %v\n", completeFileName, err)
		<-uploadControll
		erroUploadFile <- fileName
		return
	}
	defer f.Close()
	_, err = s3Client.PutObject(&s3.PutObjectInput{
		Bucket: aws.String(s3Bucket),
		Key:    aws.String(fileName),
		Body:   f,
	})
	if err != nil {
		fmt.Printf("Error uploading file %s: %v\n", completeFileName, err)
		<-uploadControll
		erroUploadFile <- fileName
		return
	}
	<-uploadControll
	fmt.Printf("File %s uploaded successfully\n", completeFileName)
}
