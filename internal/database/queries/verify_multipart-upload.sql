-- name: VerifyMultipartFileUpload :one
update upload_config.blob_upload_attempts set verified =true where id=sqlc.arg(blob_id) returning id,encode(sha256,'hex') as sha256_hash,storage_key;