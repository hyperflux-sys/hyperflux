// SPDX-License-Identifier: GPL-2.0-only
#include <linux/module.h>
#include <linux/cpuidle.h>
#include <asm/irqflags.h>
static int __cpuidle test_enter(struct cpuidle_device *dev,
                               struct cpuidle_driver *drv, int index)
{
 raw_safe_halt();
 raw_local_irq_disable();
 return index;
}
static struct cpuidle_driver driver = {
 .name = "idle-validation", .owner = THIS_MODULE,
 .states = {{ .name = "HLT", .desc = "Test HLT idle state",
              .exit_latency = 1, .target_residency = 1, .enter = test_enter }},
 .state_count = 1, .safe_state_index = 0,
};
/* CPU devices pin their owner module. Unregister them before rmmod. */
static bool enabled;
static int set_enabled(const char *value, const struct kernel_param *param)
{
 bool requested;
 int ret = kstrtobool(value, &requested);
 if (ret)
  return ret;
 if (requested)
  return -EINVAL;
 if (enabled) {
  cpuidle_unregister(&driver);
  enabled = false;
 }
 return 0;
}
static const struct kernel_param_ops enabled_ops = {
 .set = set_enabled, .get = param_get_bool,
};
module_param_cb(enabled, &enabled_ops, &enabled, 0600);
static int __init test_init(void)
{
 int ret = cpuidle_register(&driver, NULL);
 enabled = !ret;
 return ret;
}
static void __exit test_exit(void)
{
 if (enabled)
  cpuidle_unregister(&driver);
}
module_init(test_init);
module_exit(test_exit);
MODULE_LICENSE("GPL");
