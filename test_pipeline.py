"""
测试Pipeline功能的脚本 - 验证分布式链式执行
"""
from job_hive import Pipeline, Job


# 定义一些测试函数
def add_one(x):
    """给输入加1"""
    print(f"add_one called with: {x}")
    return x + 1


def multiply_by_two(x):
    """将输入乘以2"""
    print(f"multiply_by_two called with: {x}")
    return x * 2


def add_suffix(x, suffix="!"):
    """给字符串添加后缀"""
    print(f"add_suffix called with: {x}, suffix={suffix}")
    return str(x) + suffix


def test_pipeline_basic():
    """测试基本的pipeline功能 - 本地执行验证逻辑"""
    print("=" * 50)
    print("测试基本的Pipeline功能")
    print("=" * 50)

    # 创建Job实例
    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    job3 = Job(add_one)

    # 创建Pipeline
    pipeline = Pipeline(job1, job2, job3)

    # 验证pipeline结构
    assert len(pipeline) == 3
    assert pipeline.pipeline_id is not None
    print(f"✓ Pipeline创建成功，ID: {pipeline.pipeline_id}")
    print(f"✓ Pipeline包含 {len(pipeline)} 个任务")


def test_pipeline_metadata():
    """测试pipeline的元数据标记"""
    print("\n" + "=" * 50)
    print("测试Pipeline元数据标记")
    print("=" * 50)

    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    job3 = Job(add_one)

    pipeline = Pipeline(job1, job2, job3)

    # 准备入队
    pipeline_data, first_job = pipeline.prepare_for_enqueue()

    # 验证第一个任务的标记
    assert first_job.query.get('pipeline_stage') == 'start'
    assert first_job.query.get('pipeline_index') == 0
    print(f"✓ 第一个任务标记为start")

    # 验证中间任务的标记
    assert job2.query.get('pipeline_stage') == 'middle'
    assert job2.query.get('pipeline_index') == 1
    print(f"✓ 中间任务标记为middle")

    # 验证最后一个任务的标记
    assert job3.query.get('pipeline_stage') == 'end'
    assert job3.query.get('pipeline_index') == 2
    print(f"✓ 最后一个任务标记为end")


def test_pipeline_chain():
    """测试pipeline的任务链结构"""
    print("\n" + "=" * 50)
    print("测试Pipeline任务链结构")
    print("=" * 50)

    job1 = Job(add_one, 5)
    job2 = Job(multiply_by_two)
    job3 = Job(add_one)

    pipeline = Pipeline(job1, job2, job3)
    pipeline_data, first_job = pipeline.prepare_for_enqueue()

    # 验证任务链
    job_chain = pipeline_data['job_chain']
    assert job_chain[job1.job_id] == job2.job_id
    assert job_chain[job2.job_id] == job3.job_id
    assert job3.job_id not in job_chain
    print(f"✓ 任务链结构正确: {job1.job_id[:8]}... -> {job2.job_id[:8]}... -> {job3.job_id[:8]}...")


def test_pipeline_with_initial_args():
    """测试带初始参数的pipeline"""
    print("\n" + "=" * 50)
    print("测试带初始参数的Pipeline")
    print("=" * 50)

    job1 = Job(add_one)
    job2 = Job(multiply_by_two)

    pipeline = Pipeline(job1, job2)

    # 设置初始参数
    pipeline_data, first_job = pipeline.prepare_for_enqueue(10)

    # 验证第一个任务的参数已更新
    assert first_job._args == (10,)
    print(f"✓ 第一个任务的初始参数已设置: {first_job._args}")


def test_pipeline_context_manager():
    """测试Pipeline的上下文管理器"""
    print("\n" + "=" * 50)
    print("测试Pipeline的上下文管理器")
    print("=" * 50)

    job1 = Job(add_one, 0)
    job2 = Job(multiply_by_two)
    pipeline = Pipeline(job1, job2)

    with pipeline:
        pass

    # 测试pipeline是否被锁定
    assert pipeline.lock == True, "Pipeline should be locked after context exit"
    print("✓ 上下文管理器测试通过!")

    # 测试重复commit应该报错
    try:
        with pipeline:
            pass
        assert False, "Should have raised RuntimeError"
    except RuntimeError as e:
        print(f"✓ 重复commit正确报错: {e}")


def test_pipeline_add_task():
    """测试动态添加task到pipeline"""
    print("\n" + "=" * 50)
    print("测试动态添加task到Pipeline")
    print("=" * 50)

    job1 = Job(add_one, 0)
    pipeline = Pipeline(job1)

    # 动态添加任务
    job2 = Job(multiply_by_two)
    pipeline.add_task(job2)

    assert len(pipeline) == 2
    print(f"✓ 动态添加task成功，Pipeline现在有 {len(pipeline)} 个任务")


def test_job_execute_with_pipeline_result():
    """测试Job执行时接收pipeline结果"""
    print("\n" + "=" * 50)
    print("测试Job执行时接收pipeline结果")
    print("=" * 50)

    # 创建一个Job，模拟接收前一个任务的结果
    job = Job(add_one, 5)  # 初始参数是5

    # 直接执行Job（正常方式）
    result1 = job()
    assert result1 == 6, f"Expected 6, got {result1}"
    print(f"✓ Job正常执行: 5 + 1 = {result1}")

    # 创建另一个Job，测试execute_with_args方法
    job2 = Job(multiply_by_two)  # 没有初始参数
    result2 = job2.execute_with_args(10)  # 传入pipeline结果
    assert result2 == 20, f"Expected 20, got {result2}"
    print(f"✓ Job使用execute_with_args: 10 * 2 = {result2}")

    # 测试参数合并 - 验证pipeline结果作为第一个参数
    # add_suffix(x, suffix="!") - x是位置参数，suffix是关键字参数
    job3 = Job(add_suffix)  # 没有预设参数
    result3 = job3.execute_with_args("hello world")  # 传入pipeline结果作为x
    assert result3 == "hello world!", f"Expected 'hello world!', got {result3}"
    print(f"✓ Job参数合并: 'hello world' + '!' = {result3}")


if __name__ == "__main__":
    test_pipeline_basic()
    test_pipeline_metadata()
    test_pipeline_chain()
    test_pipeline_with_initial_args()
    test_pipeline_context_manager()
    test_pipeline_add_task()
    test_job_execute_with_pipeline_result()

    print("\n" + "=" * 50)
    print("所有基础测试通过!")
    print("注意: 完整的分布式测试需要Redis环境")
    print("=" * 50)
