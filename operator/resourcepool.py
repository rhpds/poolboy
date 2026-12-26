import asyncio

from datetime import timedelta
from typing import List, Mapping, TypeVar
from uuid import UUID

import kopf
import pytimeparse

import resourcehandle
import resourceprovider

from kubernetes_asyncio.client.rest import ApiException as k8sApiException
from resourcepoolscaling import ResourcePoolScaling

from kopfobject import KopfObject
from poolboy import Poolboy

ResourceHandleT = TypeVar('ResourceHandleT', bound='ResourceHandle')
ResourcePoolT = TypeVar('ResourcePoolT', bound='ResourcePool')
ResourceProviderT = TypeVar('ResourceProviderT', bound='ResourceProvider')

class ResourcePool(KopfObject):
    api_group = Poolboy.operator_domain
    api_version = Poolboy.operator_version
    api_group_version = f"{api_group}/{api_version}"
    kind = "ResourcePool"
    plural = "resourcepools"

    instances = {}
    class_lock = asyncio.Lock()

    @classmethod
    async def get(cls, name: str) -> ResourcePoolT:
        async with cls.class_lock:
            return cls.instances.get(name)

    @classmethod
    async def register(
        cls,
        annotations: kopf.Annotations,
        labels: kopf.Labels,
        meta: kopf.Meta,
        name: str,
        namespace: str,
        spec: kopf.Spec,
        status: kopf.Status,
        uid: str,
    ) -> ResourcePoolT:
        async with cls.class_lock:
            resource_pool = cls.instances.get(name)
            if resource_pool:
                resource_pool.refresh(
                    annotations = annotations,
                    labels = labels,
                    meta = meta,
                    spec = spec,
                    status = status,
                    uid = uid,
                )
            else:
                resource_pool = cls(
                    annotations = annotations,
                    labels = labels,
                    meta = meta,
                    name = name,
                    namespace = namespace,
                    spec = spec,
                    status = status,
                    uid = uid,
                )
            resource_pool.__register()
            return resource_pool

    @classmethod
    async def unregister(cls, name: str) -> ResourcePoolT|None:
        async with cls.class_lock:
            return cls.instances.pop(name, None)

    @property
    def delete_unhealthy_resource_handles(self) -> bool:
        return self.spec.get('deleteUnhealthyResourceHandles', False)

    @property
    def has_lifespan(self) -> bool:
        return 'lifespan' in self.spec

    @property
    def has_resource_provider(self) -> bool:
        """Return whether ResourceHandles for this pool are managed by a ResourceProvider."""
        return 'provider' in self.spec

    @property
    def ignore(self) -> bool:
        """Return whether this ResourcePool should be ignored"""
        return Poolboy.ignore_label in self.labels

    @property
    def lifespan_default(self) -> int:
        return self.spec.get('lifespan', {}).get('default')

    @property
    def lifespan_maximum(self) -> int:
        return self.spec.get('lifespan', {}).get('maximum')

    @property
    def lifespan_relative_maximum(self) -> int:
        return self.spec.get('lifespan', {}).get('relativeMaximum')

    @property
    def lifespan_unclaimed(self) -> int:
        return self.spec.get('lifespan', {}).get('unclaimed')

    @property
    def lifespan_unclaimed_seconds(self) -> int:
        interval = self.lifespan_unclaimed
        if interval:
            return pytimeparse.parse(interval)

    @property
    def lifespan_unclaimed_timedelta(self):
        seconds = self.lifespan_unclaimed_seconds
        if seconds:
            return timedelta(seconds=seconds)

    @property
    def max_unready(self) -> int|None:
        """Maximum number of ResourceHandles which can be unready in the pool.
        If exceeded then no further provisions will start."""
        return self.spec.get('maxUnready')

    @property
    def min_available(self) -> int:
        return self.spec.get('minAvailable', 0)

    @property
    def preference_score(self) -> float|None:
        """Preference score to apply to ResourceHandles created for ResourcePool"""
        return self.spec.get('preferenceScore')

    @property
    def resource_annotations(self) -> Mapping[str,str]|None:
        """Name/value pairs to apply as annotations on resources created for
        ResourceHandles created for this ResourcePool."""
        return self.spec.get('resourceAnnotations')

    @property
    def resource_handler_idx(self) -> int:
        """Label value used to select which resource handler pod should manage this ResourcePool."""
        return int(UUID(self.uid)) % Poolboy.resource_handler_count

    @property
    def resource_labels(self) -> Mapping[str,str]|None:
        """Name/value pairs to apply as labels on resources created for
        ResourceHandles created for this ResourcePool."""
        return self.spec.get('resourceLabels')

    @property
    def resource_provider_name(self) -> str|None:
        return self.spec.get('provider', {}).get('name')

    @property
    def resources(self) -> List[Mapping]:
        return self.spec['resources']

    @property
    def vars(self) -> Mapping:
        return self.spec.get('vars', {})

    def __register(self) -> None:
        self.instances[self.name] = self

    def __unregister(self) -> None:
        self.instances.pop(self.name, None)

    async def assign_resource_handler(self):
        """Apply label to indicate resource handler should manage this ResourcePool.
        Do not change label on items which are deleting."""
        if (
            self.deletion_timestamp is None and
            self.labels.get(Poolboy.resource_handler_idx_label) != str(self.resource_handler_idx)
        ):
            try:
                patch = [{
                    "op": "test",
                    "path": "/metadata/deletionTimestamp",
                    "value": None,
                }]
                patch.append({
                    "op": "add",
                    "path": f"/metadata/labels/{Poolboy.resource_handler_idx_label.replace('/', '~1')}",
                    "value": str(self.resource_handler_idx),
                } if self.labels else {
                    "op": "add",
                    "path": f"/metadata/labels",
                    "value": {
                        Poolboy.resource_handler_idx_label: str(self.resource_handler_idx),
                    }
                })
                await self.json_patch(patch)
            except k8sApiException as exception:
                pass

    async def get_resource_provider(self) -> ResourceProviderT:
        """Return ResourceProvider configured to manage ResourceHandle."""
        return await resourceprovider.ResourceProvider.get(self.resource_provider_name)

    async def handle_delete(self, logger: kopf.ObjectLogger):
        await resourcehandle.ResourceHandle.delete_unbound_handles_for_pool(logger=logger, resource_pool=self)

    async def manage(self, logger: kopf.ObjectLogger):
        async with self.lock:
            resource_handles = await resourcehandle.ResourceHandle.get_unbound_handles_for_pool(resource_pool=self, logger=logger)

            available_resource_handles = []
            ready_resource_handles = []
            resource_handles_for_status = []
            for resource_handle in resource_handles:
                if (
                    self.delete_unhealthy_resource_handles and
                    resource_handle.is_healthy == False and
                    resource_handle.is_deleting != True
                ):
                    logger.info(f"Deleting {resource_handle} in {self} due to failed health check")
                    await resource_handle.delete()
                    if resource_handle.resource_pool_scaling_name is not None:
                        try:
                            resource_pool_scaling = await ResourcePoolScaling.fetch(
                                name=resource_handle.resource_pool_scaling_name,
                                namespace=resource_handle.namespace,
                            )
                            await resource_pool_scaling.decrement_created_count()
                        except k8sApiException as exception:
                            if exception.status != 404:
                                raise
                    continue
                available_resource_handles.append(resource_handle)
                if resource_handle.is_ready:
                    ready_resource_handles.append(resource_handle)
                resource_handle_for_status = {
                    "name": resource_handle.name,
                }
                if resource_handle.is_healthy is not None:
                    resource_handle_for_status['healthy'] = resource_handle.is_healthy
                if resource_handle.is_ready is not None:
                    resource_handle_for_status['ready'] = resource_handle.is_ready
                resource_handles_for_status.append(resource_handle_for_status)

            min_available_deficit = self.min_available - len(available_resource_handles)
            resource_pool_scaling = await ResourcePoolScaling.get_active_scaling_for_pool(self.name)
            unready_count = len(available_resource_handles) - len(ready_resource_handles)

            while (
                (self.max_unready is None or unready_count < self.max_unready) and
                (
                    min_available_deficit > 0 or
                    (
                        resource_pool_scaling is not None and
                        resource_pool_scaling.count > resource_pool_scaling.current_count
                    )
                )
            ):
                resource_handle = await resourcehandle.ResourceHandle.create_for_pool(
                    logger=logger,
                    resource_pool=self,
                    resource_pool_scaling=resource_pool_scaling,
                )
                resource_handles_for_status.append({
                    "name": resource_handle.name,
                })
                unready_count += 1
                min_available_deficit -= 1
                if resource_pool_scaling is not None:
                    logger.info("Created %s for %s with %s", resource_handle, self, resource_pool_scaling)
                    await resource_pool_scaling.increment_created_count()
                else:
                    logger.info("Created %s for %s min available", resource_handle, self)

            patch = []
            if not self.status:
                patch.append({
                    "op": "add",
                    "path": "/status",
                    "value": {},
                })

            if self.status.get('resourceHandles') != resource_handles_for_status:
                patch.append({
                    "op": "add",
                    "path": "/status/resourceHandles",
                    "value": resource_handles_for_status,
                })

            resource_handle_count = {
                "available": len(available_resource_handles),
                "ready": len(ready_resource_handles),
            }
            if self.status.get('resourceHandleCount') != resource_handle_count:
                patch.append({
                    "op": "add",
                    "path": "/status/resourceHandleCount",
                    "value": resource_handle_count,
                })

            if patch:
                await self.json_patch_status(patch)
