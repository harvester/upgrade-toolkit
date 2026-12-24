#!/bin/sh
echo "ensure no other node is cordoned off"
while true; do
  NODES=$(kubectl get nodes -o jsonpath='{.items[?(@.spec.unschedulable==true)].metadata.name}')
  if [ -n "$NODES" ]; then
    echo "Some nodes are still cordoned off: $NODES"
    sleep 5
  else
    echo "All nodes are uncordoned. triggering upgrade."
    break
  fi
done
echo "no nodes cordoned off"
sleep 5
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} harvesterhci.io/node-upgrade-status=PreDraining --overwrite
echo "running pre-drain steps"
sleep 5
# mimic a node upgrade failure for nodes whose name contains "failure"
case "${HARVESTER_UPGRADE_NODE_NAME}" in
  *failure*)
    echo "node ${HARVESTER_UPGRADE_NODE_NAME} matches failure pattern, mimicking upgrade failure"
    exit 1
    ;;
esac
echo "pre-drain done"
echo "labelling node to indicate pre-drain is complete"
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} harvesterhci.io/node-upgrade-status=PreDrained --overwrite
kubectl drain ${HARVESTER_UPGRADE_NODE_NAME} --ignore-daemonsets --delete-emptydir-data --pod-selector '!upgrade.cattle.io/controller' --force
echo "trigger rke2 upgrade"
sleep 5
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} plan.upgrade.cattle.io/rke2-upgrade-completed=true --overwrite
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} harvesterhci.io/node-upgrade-status=PostDraining --overwrite
echo "called os upgrade"
sleep 10
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} plan.upgrade.cattle.io/os-upgrade-completed=true --overwrite
# script does not set post drained state
# this is deducated from waiting reboot state and OS being reported
# by kubelet matching the OS annotation set by upgrade script
kubectl label node ${HARVESTER_UPGRADE_NODE_NAME} harvesterhci.io/node-upgrade-status=WaitingReboot --overwrite
kubectl annotate node ${HARVESTER_UPGRADE_NODE_NAME} management.harvesterhci.io/pendingOSImage="${HARVESTER_OS_VERSION}" --overwrite

# for kind we mock OS upgrade by patching the os release file
echo "mocking OS upgrade"
sed -i "s/^PRETTY_NAME=.*/PRETTY_NAME=${HARVESTER_OS_VERSION}/" /host/etc/os-release
chroot /host /bin/sh -c "systemctl restart kubelet"