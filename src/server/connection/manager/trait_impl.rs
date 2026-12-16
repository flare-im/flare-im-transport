use super::*;

#[async_trait]
impl ConnectionRegistryPort for ConnectionRegistry {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    async fn add_connection(
        &self,
        connection_id: String,
        connection: Arc<Mutex<Box<dyn Connection>>>,
        user_id: Option<String>,
    ) -> Result<()> {
        // 注意：trait 方法不能直接传递 requires_auth，我们需要从 ServerCore 获取
        // 但这里我们暂时使用 true（需要认证），实际值应该在调用时通过 ServerCore 的 auth_enabled() 获取
        // 由于 ConnectionRegistry 不知道 ServerCore，我们暂时使用 true
        // 实际应用中，连接会在 CONNECT 消息处理时被标记为已验证
        let requires_auth = true; // 默认需要认证，如果不需要认证，连接会在 CONNECT 消息处理时被标记为已验证

        // 将 Arc<Mutex<Box<dyn Connection>>> 转换为 Box<dyn Connection>
        // 注意：这需要从 Arc 中取出，但 Arc 可能被多个地方引用
        // 对于默认实现，我们需要一个不同的方式
        // 由于 ConnectionRegistry 内部使用 Arc<Mutex<Box<dyn Connection>>>，
        // 我们需要保持一致性
        self.reserve_connection_slot(usize::MAX)?;

        let mut shard = match self.connection_shard(&connection_id).write() {
            Ok(shard) => shard,
            Err(_) => {
                self.release_connection_slot();
                return Err(TransportError::general_error(
                    "Failed to lock connection shard",
                ));
            }
        };

        if shard.contains_key(&connection_id) {
            self.release_connection_slot();
            return Err(TransportError::protocol_error(format!(
                "Connection {} already exists",
                connection_id
            )));
        }

        let mut info = ConnectionRecord::new(connection_id.clone(), requires_auth);
        info.user_id = user_id;
        let owner = info.owner();

        let entry = self.new_connection_entry(&connection_id, Arc::clone(&connection), info);
        shard.insert(connection_id.clone(), entry);

        // 如果提供了用户 ID，添加到用户连接映射
        if let Some(owner) = owner
            && let Err(err) = self.insert_user_connection(owner, &connection_id)
        {
            shard.remove(&connection_id);
            self.release_connection_slot();
            return Err(err);
        }

        Ok(())
    }

    async fn remove_connection(&self, connection_id: &str) -> Result<()> {
        ConnectionRegistry::remove_connection(self, connection_id)
    }

    async fn get_connection(
        &self,
        connection_id: &str,
    ) -> Option<(
        Arc<Mutex<Box<dyn Connection>>>,
        crate::server::connection::r#trait::ConnectionEntry,
    )> {
        ConnectionRegistry::get_connection(self, connection_id).map(|(conn, info)| {
            // 转换 ConnectionRecord 格式（从 Instant 转换为 Unix 时间戳）
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let created_at_secs = now.saturating_sub(info.created_at.elapsed().as_secs());
            let last_active_secs = now.saturating_sub(info.last_active.elapsed().as_secs());

            let trait_info = crate::server::connection::r#trait::ConnectionEntry {
                connection_id: info.connection_id,
                user_id: info.user_id,
                created_at: created_at_secs,
                last_active: last_active_secs,
                idle_timeout: info.idle_timeout,
                metadata: info.metadata,
                device_info: info.device_info.clone(),
                serialization_format: info.serialization_format,
                compression: info.compression,
                encryption: info.encryption,
                authenticated: info.authenticated,
                authenticated_at: info.authenticated_at,
                negotiation_completed: info.negotiation_completed,
                negotiation_confirmed: info.negotiation_confirmed,
                cached_parser: info.cached_parser.clone(),
                cached_pipeline: info.cached_pipeline.clone(),
            };
            (conn, trait_info)
        })
    }

    async fn get_user_connections(&self, owner: &DeviceOwner) -> Vec<String> {
        ConnectionRegistry::get_user_connections(self, owner)
    }

    async fn bind_user(&self, connection_id: &str, user_id: String) -> Result<()> {
        ConnectionRegistry::bind_user(self, connection_id, user_id)
    }

    async fn update_connection_active(&self, connection_id: &str) -> Result<()> {
        ConnectionRegistry::update_connection_active(self, connection_id)
    }

    async fn set_idle_timeout(&self, connection_id: &str, timeout: Option<Duration>) -> Result<()> {
        ConnectionRegistry::set_idle_timeout(self, connection_id, timeout)
    }

    async fn set_connection_authenticated(
        &self,
        connection_id: &str,
        user_id: Option<String>,
    ) -> Result<()> {
        // ConnectionRegistry::set_connection_authenticated 是同步方法，直接调用
        ConnectionRegistry::set_connection_authenticated(self, connection_id, user_id)
    }

    async fn list_connections(&self) -> Vec<String> {
        ConnectionRegistry::list_connections(self)
    }

    async fn connection_count(&self) -> usize {
        ConnectionRegistry::connection_count(self)
    }

    fn connection_count_snapshot(&self) -> usize {
        ConnectionRegistry::connection_count(self)
    }

    fn user_count_snapshot(&self) -> usize {
        ConnectionRegistry::user_count(self)
    }

    async fn cleanup_timeout_connections(&self, timeout: Duration) -> Vec<String> {
        let timeout_connections = self.timeout_connection_snapshots(timeout);

        for (_, connection, _) in &timeout_connections {
            let mut conn = connection.lock().await;
            let _ = conn.close().await;
        }

        self.remove_connection_snapshots(
            timeout_connections
                .iter()
                .map(|(connection_id, _, _)| connection_id.clone()),
        )
    }

    async fn send_to_connection(&self, connection_id: &str, data: &[u8]) -> Result<()> {
        let (_, connection, _) = self.get_connection_snapshot(connection_id).ok_or_else(|| {
            TransportError::protocol_error(format!("Connection {} not found", connection_id))
        })?;

        self.send_to_connection_handle(connection_id, connection, data)
            .await
    }

    async fn send_to_user(&self, owner: &DeviceOwner, data: &[u8]) -> Result<()> {
        let connections =
            self.connection_handles_for_ids(ConnectionRegistry::get_user_connections(self, owner));

        stream::iter(connections)
            .for_each_concurrent(
                self.fanout_concurrency,
                |(connection_id, connection)| async move {
                    if let Err(e) = self
                        .send_to_connection_handle(&connection_id, connection, data)
                        .await
                    {
                        tracing::warn!("Failed to send to connection {}: {:?}", connection_id, e);
                    }
                },
            )
            .await;

        Ok(())
    }

    async fn broadcast(&self, data: &[u8]) -> Result<()> {
        let connections = self.connection_handles();

        stream::iter(connections)
            .for_each_concurrent(
                self.fanout_concurrency,
                |(connection_id, connection)| async move {
                    if let Err(e) = self
                        .send_to_connection_handle(&connection_id, connection, data)
                        .await
                    {
                        tracing::warn!(
                            "Failed to broadcast to connection {}: {:?}",
                            connection_id,
                            e
                        );
                    }
                },
            )
            .await;

        Ok(())
    }

    async fn broadcast_except(&self, data: &[u8], exclude_connection_id: &str) -> Result<()> {
        let connections = self.connection_handles_except(exclude_connection_id);

        stream::iter(connections)
            .for_each_concurrent(
                self.fanout_concurrency,
                |(connection_id, connection)| async move {
                    if let Err(e) = self
                        .send_to_connection_handle(&connection_id, connection, data)
                        .await
                    {
                        tracing::warn!(
                            "Failed to broadcast to connection {}: {:?}",
                            connection_id,
                            e
                        );
                    }
                },
            )
            .await;

        Ok(())
    }

    async fn send_frame_to(
        &self,
        connection_id: &str,
        frame: &crate::protocol::Frame,
        parser: Option<&crate::MessageParser>,
    ) -> Result<()> {
        let snapshot = self.get_connection_snapshot(connection_id).ok_or_else(|| {
            TransportError::connection_failed(format!("连接 {} 不存在", connection_id))
        })?;

        self.send_frame_to_snapshot(snapshot, frame, parser).await
    }

    async fn send_frame_to_connections(
        &self,
        connection_ids: &[String],
        frame: &crate::protocol::Frame,
    ) -> (i32, i32) {
        self.fanout_frame_grouped_by_encoding(connection_ids.to_vec(), frame)
            .await
    }

    async fn send_frame_to_user(
        &self,
        owner: &DeviceOwner,
        frame: &crate::protocol::Frame,
        parser: Option<&crate::MessageParser>,
    ) -> Result<()> {
        let connection_ids = ConnectionRegistry::get_user_connections(self, owner);

        if let Some(parser) = parser {
            let connections = self.connection_auth_snapshots_for_ids(connection_ids);
            let data = match parser.serialize(frame) {
                Ok(data) => data,
                Err(e) => {
                    tracing::warn!(
                        "Failed to serialize frame for user {} in app {}: {:?}",
                        owner.user_id(),
                        owner.app_id(),
                        e
                    );
                    return Ok(());
                }
            };

            let successful_ids = self
                .fanout_serialized_frame_to_auth_snapshots(
                    connections,
                    frame,
                    &data,
                    "send_frame_to_user",
                )
                .await;
            self.update_connections_active(successful_ids);

            return Ok(());
        }

        let connections = self.connection_snapshots_for_ids(connection_ids);
        let successful_ids = self
            .fanout_frame_to_snapshots(connections, frame, parser, "send_frame_to_user")
            .await;
        self.update_connections_active(successful_ids);

        Ok(())
    }

    async fn broadcast_frame(
        &self,
        frame: &crate::protocol::Frame,
        parser: Option<&crate::MessageParser>,
    ) -> Result<()> {
        if let Some(parser) = parser {
            let connections = self.connection_auth_snapshots();
            let data = match parser.serialize(frame) {
                Ok(data) => data,
                Err(e) => {
                    tracing::warn!("Failed to serialize broadcast frame: {:?}", e);
                    return Ok(());
                }
            };

            let successful_ids = self
                .fanout_serialized_frame_to_auth_snapshots(
                    connections,
                    frame,
                    &data,
                    "broadcast_frame",
                )
                .await;
            self.update_connections_active(successful_ids);

            return Ok(());
        }

        let connections = self.connection_snapshots();
        let successful_ids = self
            .fanout_frame_to_snapshots(connections, frame, parser, "broadcast_frame")
            .await;
        self.update_connections_active(successful_ids);

        Ok(())
    }

    async fn broadcast_frame_except(
        &self,
        frame: &crate::protocol::Frame,
        exclude_connection_id: &str,
        parser: Option<&crate::MessageParser>,
    ) -> Result<()> {
        if let Some(parser) = parser {
            let connections = self.connection_auth_snapshots_except(exclude_connection_id);
            let data = match parser.serialize(frame) {
                Ok(data) => data,
                Err(e) => {
                    tracing::warn!("Failed to serialize broadcast frame: {:?}", e);
                    return Ok(());
                }
            };

            let successful_ids = self
                .fanout_serialized_frame_to_auth_snapshots(
                    connections,
                    frame,
                    &data,
                    "broadcast_frame_except",
                )
                .await;
            self.update_connections_active(successful_ids);

            return Ok(());
        }

        let connections = self.connection_snapshots_except(exclude_connection_id);
        let successful_ids = self
            .fanout_frame_to_snapshots(connections, frame, parser, "broadcast_frame_except")
            .await;
        self.update_connections_active(successful_ids);

        Ok(())
    }
}
